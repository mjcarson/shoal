//! The command line a schema's terminal UI runs
//!
//! A schema's program is one line:
//!
//! ```ignore
//! fn main() -> shoalctl::Result<()> {
//!     shoalctl::cli::main_blocking::<MyDbClient>()
//! }
//! ```
//!
//! With no arguments it opens the terminal UI against the cluster the operator is working
//! with: the inventory named with `-i`, else the project's `inventory.yml`, else the config's
//! `default_inventory` ([F63](../../docs/src/features/shoaladm.md)), else `127.0.0.1:12000`,
//! which is what every program built against [`crate::run`] did before it had a command line.
//! A deployed cluster is connected to as its admin. An address is connected to as nobody, or as `--user`, whose password is
//! asked for or read from the environment ([`crate::password`]), and in the clear unless `--ca` names who signed its certificate.
//!
//! The same config's `shoalctl` section holds the UI's own settings ([`crate::settings`]), with those
//! of the cluster the inventory names laid over them. An address is no cluster the config could name,
//! so it is opened with the section's own. `--read-only` refuses every write whatever they say, and
//! nothing here lifts a `read_only` they give ([`crate::guard`]).
//!
//! `-e` and `-f` run statements with no UI at all ([`crate::script`]): their rows go to stdout, what each write did and what went
//! wrong to stderr, and the process exits 1 at the first that fails. So a query can be run by a shell script, cron or CI.
//!
//! `resume` opens the UI with the tabs that an earlier session had ([`crate::resume`]), picked from a list or named by its id. None of
//! their queries is run.
//!
//! A program with commands of its own takes [`TuiArgs`] as one of them and hands it to [`run`],
//! as the TMDB dataset loader does with its `tui`
//! ([F54](../../docs/src/features/tmdb-dataset-deployment.md)).

use clap::{Args, Parser, Subcommand};
use rkyv::Archive;
use shoal::client::{ClientOptions, ConnectError, Errors, Shoal};
use shoal::shared::auth::Credentials;
use shoal::shared::tls::TlsClientOptions;
use shoal::traits::QuerySupport;
use shoaladm::cli::ProjectArgs;
use shoaladm::config::{self, Config};
use shoaladm::deploy::Deployment;
use shoaladm::deploy::ops::record_names;
use std::io::{IsTerminal, Write};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::watch;
use uuid::Uuid;

use crate::guard::Access;
use crate::history::{History, Place};
use crate::link;
use crate::log;
use crate::password::password;
use crate::resume::{Resume, Sessions, short};
use crate::saved::Files;
use crate::script::{self, Halt, Script, Shown, Streams};
use crate::session::{Deployed, Session};
use crate::settings::SettingsFile;

/// The address the terminal UI connects to when nothing names a cluster
pub const DEFAULT_ADDR: &str = "127.0.0.1:12000";

/// Query a Shoal database in a terminal, or from a script with -e or -f
#[derive(Parser, Debug)]
#[command(author, version, about)]
pub struct Cli {
    /// The project the schema is in; the current directory if not given
    #[clap(flatten)]
    pub project: ProjectArgs,
    /// Where to connect
    #[clap(flatten)]
    pub tui: TuiArgs,
}

/// What to open the terminal UI with
#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum TuiCommand {
    /// Open the tabs an earlier session had, running none of their queries
    Resume {
        /// The session, by its id or the start of it; one is picked from a list if not given
        id: Option<String>,
    },
}

/// Where the terminal UI connects, or the statements to run in its place
#[derive(Args, Debug, Clone, Default)]
pub struct TuiArgs {
    /// A node to connect to, as nobody unless --user is given; 127.0.0.1:12000 when nothing names a cluster
    #[clap(long, global = true, conflicts_with = "inventory")]
    pub addr: Option<String>,
    /// The user to log in to --addr as; the password is read from SHOAL_PASSWORD, or asked for if that is not set
    #[clap(long, global = true, value_name = "NAME", requires = "addr", conflicts_with = "inventory")]
    pub user: Option<String>,
    /// Connect to --addr over TLS, trusting the certificates this PEM file's authority signed
    #[clap(long, global = true, value_name = "PEM", requires = "addr", conflicts_with = "inventory")]
    pub ca: Option<PathBuf>,
    /// The name --addr's certificate is for, where that is not the address
    #[clap(long, global = true, value_name = "NAME", requires = "addr", requires = "ca", conflicts_with = "inventory")]
    pub server_name: Option<String>,
    /// A deployed cluster to connect to as its admin; the project's inventory.yml or the config's default if not given
    #[clap(long, short, global = true)]
    pub inventory: Option<PathBuf>,
    /// Refuse every write, whatever the config says
    #[clap(long, global = true)]
    pub read_only: bool,
    /// The theme to draw the UI in, over the config's: dark, light, one of your own in the config's themes/, or any other a wrong name lists
    #[clap(long, global = true, value_name = "NAME")]
    pub theme: Option<String>,
    /// Run these statements, a `;` between each, and exit without opening the UI; may be given more than once
    #[clap(long, short, value_name = "STATEMENTS", allow_hyphen_values = true, conflicts_with = "file")]
    pub execute: Vec<String>,
    /// Run the statements of a file, or of stdin for `-`, and exit without opening the UI
    #[clap(long, short, value_name = "FILE")]
    pub file: Option<PathBuf>,
    /// What the rows of `-e` and `-f` are written as; a table to a terminal and CSV to anything else if not given
    #[clap(long, value_enum)]
    pub format: Option<Shown>,
    /// Have an IMPORT send the rows it can read and write the others to its refused file, rather than refuse the whole file
    #[clap(long, global = true)]
    pub skip_bad_rows: bool,
    /// What to open the UI with, which is one empty tab if not given
    #[clap(subcommand)]
    pub command: Option<TuiCommand>,
}

impl TuiArgs {
    /// What to log in to the address with and encrypt by, asking for a password if one is to be typed
    ///
    /// # Arguments
    ///
    /// * `addr` - The address
    ///
    /// # Errors
    ///
    /// When there is a user and no password to be had.
    fn options(&self, addr: &str) -> Result<ClientOptions, String> {
        let mut options = ClientOptions::new();
        if let Some(ca) = &self.ca {
            let mut tls = TlsClientOptions::new(ca);
            if let Some(name) = &self.server_name {
                tls = tls.server_name(name);
            }
            options = options.tls(tls);
        }
        if let Some(user) = &self.user {
            options = options.credentials(Credentials::scram(user, password(user, addr)?));
        }
        Ok(options)
    }

    /// Find the session that is to be resumed, if one is, before anything is connected to
    ///
    /// # Arguments
    ///
    /// * `sessions` - The inventory's sessions
    ///
    /// # Errors
    ///
    /// When there is none to pick from, the id names none or several, or it cannot be read.
    fn resumed(&self, sessions: &Sessions) -> Result<Option<Resume>, String> {
        let Some(TuiCommand::Resume { id }) = &self.command else { return Ok(None) };
        if let Some(id) = id {
            let claimed = sessions.named(id).and_then(|id| sessions.claim(id))?;
            return Ok(Some(Resume::One(Box::new(claimed))));
        }
        let read = sessions.read();
        match (read.sessions.is_empty(), read.problems.into_iter().next()) {
            (true, Some(why)) => Err(why),
            (true, None) => Err("no session was kept here yet".to_owned()),
            (false, _) => Ok(Some(Resume::Pick)),
        }
    }

    /// The command that resumes a session of whatever these arguments connect to
    ///
    /// # Arguments
    ///
    /// * `id` - The session
    fn resumes(&self, id: Uuid) -> String {
        let mut command = "shoalctl".to_owned();
        let paths = [("-i", &self.inventory), ("--ca", &self.ca)].map(|(flag, path)| (flag, path.as_ref().map(|path| path.display().to_string())));
        let names = [("--addr", &self.addr), ("--user", &self.user), ("--server-name", &self.server_name)].map(|(flag, name)| (flag, name.clone()));
        for (flag, value) in paths.into_iter().chain(names) {
            if let Some(value) = value {
                command.push_str(&format!(" {flag} {value}"));
            }
        }
        format!("{command} resume {}", short(id))
    }

    /// Read the statements that are to be run in place of opening the UI, if any are
    ///
    /// # Errors
    ///
    /// When their file cannot be read, or one does not parse, naming its line.
    pub fn script<S: QuerySupport>(&self) -> Result<Option<Script>, String> {
        let texts = match &self.file {
            Some(path) => {
                let name = path.display().to_string();
                // a file of that very name is still reached as `./-`
                let read = match name.as_str() {
                    "-" => std::io::read_to_string(std::io::stdin()),
                    _ => std::fs::read_to_string(path),
                };
                let place = if name == "-" { "stdin".to_owned() } else { name };
                let text = read.map_err(|error| format!("{place}: {error}"))?;
                vec![(place, text)]
            }
            None if self.execute.is_empty() => return Ok(None),
            // each is told from the others where there are several
            None => {
                let many = self.execute.len() > 1;
                let place = |at: usize| if many { format!("-e {}", at + 1) } else { "-e".to_owned() };
                self.execute.iter().enumerate().map(|(at, text)| (place(at), text.clone())).collect()
            }
        };
        Script::parse::<S>(&texts, self.skip_bad_rows).map(Some).map_err(|failure| failure.to_string())
    }
}

/// Run a terminal UI for a schema, reading where to connect from the process arguments
///
/// # Errors
///
/// Whatever the UI failed with.
pub async fn main<S>() -> color_eyre::Result<()>
where
    S: QuerySupport + Send + Sync + 'static,
    S::TableNames: Send,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as Archive>::Archived: Send
        + rkyv::Deserialize<
            S::ResponseKinds,
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    // parse where we were asked to connect, and open the UI there
    let cli = Cli::parse();
    run::<S>(&cli.project, cli.tui).await
}

/// Run a terminal UI for a schema on a runtime of its own
///
/// The whole of a schema's terminal UI program: what the wrapper `shoalctl` generates calls,
/// and what one written by hand calls, so neither needs a runtime dependency of its own.
///
/// # Errors
///
/// When the runtime cannot be built, or whatever the UI failed with.
pub fn main_blocking<S>() -> color_eyre::Result<()>
where
    S: QuerySupport + Send + Sync + 'static,
    S::TableNames: Send,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as Archive>::Archived: Send
        + rkyv::Deserialize<
            S::ResponseKinds,
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    // a runtime like the one `#[tokio::main]` builds; `run` installs the error reporter itself
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(main::<S>())
}

/// Run a script with no UI, its rows on stdout and everything else on stderr
///
/// # Arguments
///
/// * `session` - What to run it through
/// * `access` - Whether it may write
/// * `script` - The script
/// * `format` - What its rows are written as, if that was said
///
/// # Errors
///
/// What to say of why it did not run to its end, which is nothing where whatever read its rows had enough.
async fn run_script<S>(session: &Session<S>, access: &Access, script: &Script, format: Option<Shown>) -> Result<(), String>
where
    S: QuerySupport + Send + Sync + 'static,
    S::TableNames: Send,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as Archive>::Archived: Send
        + rkyv::Deserialize<
            S::ResponseKinds,
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    // naming a write here is what a second Enter is in the UI, but a read-only session takes none of it
    if script.writes() > 0 {
        access.check(script.kind()).map_err(|refused| refused.to_string())?;
    }
    let shown = format.unwrap_or_else(|| Shown::unless_told(std::io::stdout().is_terminal()));
    // nothing asks it to stop: a key that interrupts it ends the process
    let (_asks, stop) = watch::channel(false);
    match script::run(session, script, shown, &mut Streams::default(), stop).await {
        Ok(()) => Ok(()),
        Err(Halt::Failed(failure)) => Err(failure.to_string()),
        Err(Halt::Closed | Halt::Stopped) => Err(String::new()),
    }
}

/// End the process as a failed command does, saying why on stderr if there is anything to say
///
/// # Arguments
///
/// * `why` - Why
fn fail(why: &str) -> ! {
    if !why.is_empty() {
        // with stderr closed there is nobody to tell
        let _ = writeln!(std::io::stderr(), "{why}");
    }
    std::process::exit(1)
}

/// Open the terminal UI for a schema where the arguments say, or run the statements they hold in its place
///
/// A script that does not run to its end ends the process, with a status of 1.
///
/// # Arguments
///
/// * `project` - What the command line said about the project, for the inventory's default
/// * `args` - Where to connect
///
/// # Errors
///
/// When the config holds a setting the UI cannot take, or whatever the UI failed with.
pub async fn run<S>(project: &ProjectArgs, args: TuiArgs) -> color_eyre::Result<()>
where
    S: QuerySupport + Send + Sync + 'static,
    S::TableNames: Send,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    <S::ResponseKinds as Archive>::Archived: Send
        + rkyv::Deserialize<
            S::ResponseKinds,
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    // before anything can build an error, since the first one built fixes how every other is reported
    crate::report_errors();
    // the statements are read first, and a format for rows that nothing will write is refused
    let script = match args.script::<S>() {
        // a script opens no UI, so there is nothing to resume a session in
        Ok(Some(_)) if args.command.is_some() => fail("resume opens the UI, and -e and -f run with none: give one or the other"),
        Ok(None) if args.format.is_some() => fail("--format is of the rows of -e or -f, and neither was given"),
        Ok(script) => script,
        // a statement that does not parse needs no node to say so
        Err(why) => fail(&why),
    };
    // a setting that means nothing is refused before anything is connected to
    let settings = SettingsFile::load()?;
    // an address is no cluster; anything else is a deployed one, or the default address when nothing names one
    let deployment = match (&args.addr, inventory(project, args.inventory.as_deref())?) {
        // only its state is needed, not the program it was deployed with
        (None, Some(path)) => Some(Deployment::attach(&path)?),
        _ => None,
    };
    // the flag goes over whatever the cluster was given, and only takes writing away
    let cluster = deployment.as_ref().map(|deployment| deployment.inventory.name.as_str());
    let themes = settings.themes().clone();
    let settings = settings.for_cluster(cluster).skip_bad_rows(args.skip_bad_rows);
    let mut settings = settings.themed(args.theme.as_deref(), &themes).unwrap_or_else(|why| fail(&format!("--theme: {why}")));
    if args.read_only {
        settings = settings.read_only();
    }
    // log before anything is connected to, so why a connection failed is in it
    let log = log::start(settings.log_level);
    let addr = args.addr.as_deref().unwrap_or(DEFAULT_ADDR);
    // the sessions are the cluster's, or the address's where that is all there is to go by
    let place = cluster.map_or(Place::Address(addr), Place::Cluster);
    // no text of a query is kept on disk where the history keeps none
    let sessions = match settings.history.0 {
        0 => Sessions::none("no session is kept, since `history` is 0"),
        _ => Sessions::open(place, settings.sessions),
    };
    // one that is not there is said before a login is asked for
    let resume = args.resumed(&sessions).unwrap_or_else(|why| fail(&why));
    // a deployed cluster is connected to as its admin, and an address as whoever was named
    let (shoal, deployed) = match &deployment {
        Some(deployment) => {
            let record = deployment.state.record()?;
            // what the inventory calls the cluster and its nodes, which the figures are drawn under
            let deployed = Deployed { name: deployment.inventory.name.clone(), nodes: record_names(&record) };
            (deployment.any_member::<S>(&record).await?, Some(deployed))
        }
        None => {
            let options = args.options(addr).unwrap_or_else(|why| fail(&why));
            (connect::<S>(addr, options).await.unwrap_or_else(|why| fail(&format!("{addr}: {why}"))), None)
        }
    };
    // a member it is to begin pinned to is connected to before anything is asked
    let session = Session::open(shoal, settings.reads, settings.node.as_deref()).await;
    let session = session.map_err(|why| color_eyre::eyre::eyre!("node: {why}"))?.of_deployed(deployed);
    if let Some(script) = script {
        let ran = run_script(&session, &settings.access, &script, args.format).await;
        // what is still to be logged is written before the process ends
        drop(log);
        return ran.map_err(|why| fail(&why));
    }
    // the queries run before are kept by the same name
    let history = History::open(place, settings.history);
    // and so are the queries the user saved, a project's being in the directory its inventory would be
    let files = Files::open(place, project.dir().map_err(|error| error.to_string()));
    if let Some(id) = crate::run_with(session, settings, themes, &log, history, files, sessions, resume).await? {
        println!("resume this session with: {}", args.resumes(id));
    }
    Ok(())
}

/// Which inventory the UI opens: the flag, the project's file or the config's default, or none
///
/// # Arguments
///
/// * `project` - What the command line said about the project
/// * `flag` - The `-i` given, if any
///
/// # Errors
///
/// When the config cannot be read.
fn inventory(project: &ProjectArgs, flag: Option<&std::path::Path>) -> color_eyre::Result<Option<PathBuf>> {
    let config = Config::load()?;
    let dir = project.dir().ok();
    // nothing naming a cluster is not an error here: the default address is
    Ok(config::inventory(flag, dir.as_deref(), &config).ok())
}

/// Connect to a node
///
/// # Arguments
///
/// * `addr` - The node
/// * `options` - What to log in with and encrypt by
///
/// # Errors
///
/// Why it could not be, and which flag would let it where one would.
async fn connect<S>(addr: &str, options: ClientOptions) -> Result<Arc<Shoal<S>>, String>
where
    S: QuerySupport + Send + Sync + 'static,
    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    let (nobody, clear) = (matches!(options.credentials, Credentials::None), options.tls.is_none());
    let connected = Shoal::<S>::with_options(addr, options).await;
    connected.map(Arc::new).map_err(|error| {
        let why = link::why(&error);
        match &error {
            Errors::Handshake(ConnectError::Protocol(_)) if nobody && why == "it asks for a login" => {
                format!("{why}: name a user with --user")
            }
            // a node that serves TLS reads the hello of one that does not as no record of its own, and hangs up
            Errors::Handshake(ConnectError::Io(error)) if clear && link::hung_up(error.kind()) => {
                format!("{why}, as a node that serves TLS does: name its certificate authority with --ca")
            }
            _ => why,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::theme::{Builtin, Choice, Themes};

    /// Parse a terminal UI command line
    ///
    /// # Arguments
    ///
    /// * `args` - The arguments after the program's name
    fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
        Cli::try_parse_from(std::iter::once("shoalctl").chain(args.iter().copied()))
    }

    /// No subcommand is needed, an address and an inventory exclude each other, and the
    /// project flags are taken
    #[test]
    fn the_ui_needs_no_subcommand() {
        let cli = parse(&[]).unwrap();
        assert_eq!(cli.tui.addr, None);
        assert_eq!(cli.tui.inventory, None);
        let cli = parse(&["-i", "lab.yml", "--project", "/src/demo", "--db", "Demo"]).unwrap();
        assert_eq!(cli.tui.inventory, Some(PathBuf::from("lab.yml")));
        assert_eq!(cli.project.db.as_deref(), Some("Demo"));
        assert_eq!(parse(&["--addr", "10.0.0.1:12000"]).unwrap().tui.addr.as_deref(), Some("10.0.0.1:12000"));
        assert!(parse(&["--addr", "10.0.0.1:12000", "-i", "lab.yml"]).is_err());
        assert!(parse(&["tui"]).is_err());
        assert!(parse(&["cluster", "status"]).is_err());
    }

    /// A session is read-only only when asked, wherever it connects
    #[test]
    fn read_only_is_taken_wherever_it_connects() {
        assert!(!parse(&[]).unwrap().tui.read_only);
        for args in [
            &["--read-only"][..],
            &["--read-only", "--addr", "10.0.0.1:12000"],
            &["-i", "lab.yml", "--read-only"],
        ] {
            assert!(parse(args).unwrap().tui.read_only, "{args:?}");
        }
        // it takes no value, so it cannot be used to lift a config's setting
        assert!(parse(&["--read-only=false"]).is_err());
    }

    /// A theme is named wherever it connects, over the config's, one of the user's own too, and one there is none of is refused with those there are
    #[test]
    fn a_theme_is_named() {
        assert_eq!(parse(&[]).unwrap().tui.theme, None);
        for args in [&["--theme", "nord"][..], &["-i", "lab.yml", "resume", "--theme", "nord"]] {
            assert_eq!(parse(args).unwrap().tui.theme, Some("nord".to_owned()), "{args:?}");
        }
        // with none given the config's is kept
        let home = tempfile::tempdir().expect("a directory");
        std::fs::write(home.path().join("prod.yaml"), "extends: nord").expect("a theme");
        let themes = Themes::read(home.path());
        let light = crate::settings::Settings { theme: Builtin::Light.into(), ..Default::default() };
        let themed = |name| light.clone().themed(name, &themes).map(|settings| settings.theme);
        assert_eq!(themed(None), Ok(Builtin::Light.into()));
        assert_eq!(themed(Some("nord")), Ok(Builtin::Nord.into()));
        assert_eq!(themed(Some("prod")), Ok(Choice::Own("prod".to_owned())));
        let refused = themed(Some("norde")).unwrap_err();
        assert!(refused.contains("norde") && refused.contains("high-contrast") && refused.contains("prod"), "{refused}");
    }

    /// A user, a CA and a server name are of an address alone, and nothing takes a password
    #[test]
    fn a_login_is_of_an_address() {
        let addr = ["--addr", "10.0.0.1:12000"];
        let tui = parse(&[&addr[..], &["--user", "admin", "--ca", "ca.pem", "--server-name", "db"]].concat()).unwrap().tui;
        assert_eq!((tui.user.as_deref(), tui.ca, tui.server_name.as_deref()), (Some("admin"), Some("ca.pem".into()), Some("db")));
        for flag in [["--user", "admin"], ["--ca", "ca.pem"], ["--server-name", "db"]] {
            let refused = parse(&flag).unwrap_err().to_string();
            assert!(refused.contains("--addr"), "{refused}");
            // an inventory is of a cluster with a login of its own
            let refused = parse(&[&["-i", "lab.yml"], &flag[..]].concat()).unwrap_err().to_string();
            assert!(refused.contains(flag[0]) && refused.contains("--inventory"), "{refused}");
        }
        // a name is only ever asked of a certificate
        assert!(parse(&[&addr[..], &["--server-name", "db"]].concat()).unwrap_err().to_string().contains("--ca"));
        let command = <Cli as clap::CommandFactory>::command();
        assert!(!command.get_arguments().any(|flag| flag.get_id().as_str().contains("password")));
        for flag in ["--password", "--pass", "-p"] {
            assert!(parse(&[&addr[..], &["--user", "admin", flag, "hunter2"]].concat()).is_err(), "{flag}");
        }
    }

    /// A session is resumed by a command, picked or named, the flags on either side of it
    #[test]
    fn a_session_is_resumed_by_a_command() {
        let resume = |id: Option<&str>| Some(TuiCommand::Resume { id: id.map(str::to_owned) });
        assert_eq!(parse(&[]).unwrap().tui.command, None);
        assert_eq!(parse(&["resume"]).unwrap().tui.command, resume(None));
        for args in [&["-i", "lab.yml", "resume", "3f2a"][..], &["resume", "3f2a", "-i", "lab.yml"], &["resume", "-i", "lab.yml", "3f2a"]] {
            let tui = parse(args).unwrap().tui;
            assert_eq!((tui.command, tui.inventory), (resume(Some("3f2a")), Some(PathBuf::from("lab.yml"))), "{args:?}");
        }
        // as the wrapper adds what it was built from, and as a login is given
        let cli = parse(&["--addr", "10.0.0.1:12000", "--user", "admin", "resume", "--project", "/src/demo", "--db", "Demo"]).unwrap();
        assert_eq!((cli.tui.command, cli.tui.user.as_deref(), cli.project.db.as_deref()), (resume(None), Some("admin"), Some("Demo")));
        // and what is printed on the way out is a command that does it
        let args = ["--addr", "10.0.0.1:12000", "--user", "admin"];
        let command = parse(&args).unwrap().tui.resumes(Uuid::from_u128(0x3f2a_9c1e << 96));
        assert_eq!(command, "shoalctl --addr 10.0.0.1:12000 --user admin resume 3f2a9c1e");
    }

    /// Statements come from `-e`, as often as it is given, or from a file, and never from both
    #[test]
    fn statements_come_from_one_place() {
        let tui = parse(&["-e", "SCAN Movie", "-e", "-- none", "--format", "ndjson"]).unwrap().tui;
        assert_eq!((tui.execute.len(), tui.file, tui.format), (2, None, Some(Shown::Ndjson)));
        assert_eq!(parse(&["-f", "-"]).unwrap().tui.file, Some(PathBuf::from("-")));
        assert!(parse(&["-e", "SCAN Movie", "-f", "a.shql"]).is_err());
        assert!(parse(&["-f", "a.shql", "--format", "xml"]).is_err());
    }
}
