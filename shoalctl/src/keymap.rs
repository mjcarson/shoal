//! The keymap: each thing the UI does as a named action, and the keys bound to it in each context
//!
//! This is the only module that names a key. [`App`](crate::app::App) says which [`Context`]s are active,
//! innermost first, and [`Keymap::resolve`] answers what a key press means in them. The shortcut overlay is
//! drawn from the same map, so it cannot list a key that does something else.
//!
//! A [`Preset`] binds every action, and a user's own [`KeysConfig`] is laid over it.
//!
//! **An answer the terminal gave too late is never a key press.** It arrives as keys, and [`Late`] takes it out of them.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::fmt;
use std::time::{Duration, Instant};

/// How long after a key of a late answer another is still taken to be of it
const LATE_GAP: Duration = Duration::from_secs(1);

/// The most keys one late answer is taken to have
const LATE_KEYS: usize = 256;

/// What each answer that reaches the UI as key presses starts with, the first of them held with alt: kitty's, the name's
/// and the background colour's
const LATE_STARTS: [&str; 3] = ["_G", "P>|", "]11;"];

/// Generate [`Action`] from one list, so an action cannot be without a name or a description
macro_rules! actions {
    ($($variant:ident, $name:literal, $description:literal;)*) => {
        /// Something the UI does, which a key can be bound to
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum Action {
            $(#[doc = $description] $variant,)*
        }

        impl Action {
            /// Every action there is
            pub const ALL: &'static [Action] = &[$(Action::$variant,)*];

            /// The name a config calls this action by
            pub fn name(self) -> &'static str {
                match self {
                    $(Action::$variant => $name,)*
                }
            }

            /// What this action does, as it is shown to a user
            pub fn description(self) -> &'static str {
                match self {
                    $(Action::$variant => $description,)*
                }
            }
        }
    };
}

actions! {
    CancelKeys, "cancel_keys", "Forget the keys pressed so far";
    NextCompletion, "next_completion", "Next suggestion";
    PreviousCompletion, "previous_completion", "Previous suggestion";
    AcceptCompletion, "accept_completion", "Accept the suggestion";
    CloseCompletions, "close_completions", "Close the suggestions";
    ShowCompletions, "show_completions", "Show every suggestion";
    ApplyFix, "apply_fix", "Put the fix an error offers in the query";
    SendPreviewed, "send_previewed", "Send the previewed write";
    ForgetPreview, "forget_preview", "Forget the previewed write";
    RunQuery, "run_query", "Run the query";
    Cancel, "cancel", "Cancel what the tab is running";
    DeleteBefore, "delete_before", "Delete the character before the cursor";
    DeleteAt, "delete_at", "Delete the character at the cursor";
    CursorLeft, "cursor_left", "Move left in the query";
    CursorRight, "cursor_right", "Move right in the query";
    CursorStart, "cursor_start", "Move to the start of the line";
    CursorEnd, "cursor_end", "Move to the end of the line";
    WordLeft, "word_left", "Move to the start of the word before";
    WordRight, "word_right", "Move to the end of the word after";
    DeleteWordBefore, "delete_word_before", "Delete back to the start of a word";
    DeleteWordAt, "delete_word_at", "Delete to the end of a word";
    NewLine, "new_line", "Start a new line in the query";
    UndoQuery, "undo_query", "Undo the last edit to the query";
    RedoQuery, "redo_query", "Do the edit undone last again";
    EditQuery, "edit_query", "Edit the query in your own editor";
    PreviousQuery, "previous_query", "Move up a line, or to the query run before";
    NextQuery, "next_query", "Move down a line, or to the query run after";
    SearchHistory, "search_history", "Search the queries run, then go to the next found";
    UseQuery, "use_query", "Put the query found in the query box";
    CloseSearch, "close_search", "Close the search";
    OpenSaved, "open_saved", "List the saved queries";
    RunSaved, "run_saved", "Run the query, or preview it if it writes";
    EditSaved, "edit_saved", "Put the query in the query box";
    DeleteSaved, "delete_saved", "Delete the saved query, asked twice";
    CloseSaved, "close_saved", "Close the saved queries";
    SaveQuery, "save_query", "Save the query under a name";
    KeepQuery, "keep_query", "Save it under this name";
    SwitchWhose, "switch_whose", "Save to your own queries, or the project's";
    CloseSave, "close_save", "Close without saving";
    OpenSessions, "open_sessions", "List the sessions kept, to resume one";
    ResumeSession, "resume_session", "Resume the session, running nothing";
    DescribeSession, "describe_session", "Say what the session is for";
    DeleteSession, "delete_session", "Delete the session, asked twice";
    CloseSessions, "close_sessions", "Close the sessions";
    KeepDescription, "keep_description", "Keep what the session is for";
    LeaveDescription, "leave_description", "Leave what the session is for as it was";
    OpenThemes, "open_themes", "List the themes, each drawn as the cursor comes to it";
    KeepTheme, "keep_theme", "Keep the theme for this session";
    CloseThemes, "close_themes", "Go back to the theme there was";
    OpenPalette, "open_palette", "Find an action, a table or a saved query";
    ShowKeys, "show_keys", "List every key, and where it works";
    CloseKeys, "close_keys", "Close the list of keys";
    ChooseFound, "choose_found", "Run or open what was found";
    ClosePalette, "close_palette", "Close the palette";
    LeaveQueryBox, "leave_query_box", "Leave the query box";
    FocusQuery, "focus_query", "Focus the query box";
    ClearQuery, "clear_query", "Clear the query box";
    EnterInsert, "enter_insert", "Enter insert mode";
    LeaveInsert, "leave_insert", "Leave insert mode";
    MoveDown, "move_down", "Move down a row";
    MoveUp, "move_up", "Move up a row";
    MoveLeft, "move_left", "Move left a column";
    MoveRight, "move_right", "Move right a column";
    PageDown, "page_down", "Move down a screen";
    PageUp, "page_up", "Move up a screen";
    GoToEnd, "go_to_end", "Go to the last row, and a scan's next page";
    GoToStart, "go_to_start", "Go to the first row";
    ToggleSelecting, "toggle_selecting", "Enter or leave select mode";
    SelectRow, "select_row", "Select the row, then the next";
    WidenToRows, "widen_to_rows", "Widen the selection to whole rows";
    SelectColumn, "select_column", "Select the column, then the next";
    SelectAll, "select_all", "Select every row";
    DropSelection, "drop_selection", "Drop the selection to the cursor";
    SwapEnds, "swap_ends", "Swap which end of the selection moves";
    ClearSelection, "clear_selection", "Drop the selection, or go back to the cells";
    CopyTsv, "copy_tsv", "Copy what is selected, as TSV";
    CopyCsv, "copy_csv", "Copy what is selected, as CSV";
    CopyJson, "copy_json", "Copy what is selected, as JSON";
    CopyInserts, "copy_inserts", "Copy the rows selected, as INSERTs";
    SortColumn, "sort_column", "Sort the rows loaded by this column, then reverse, then stop";
    OpenMenu, "open_menu", "List what can be done to the cell";
    ChooseItem, "choose_item", "Do what is under the menu's cursor";
    CloseMenu, "close_menu", "Close the menu";
    ToggleDetail, "toggle_detail", "Show the row whole beside the rows, or put it away";
    ToggleExpanded, "toggle_expanded", "Show every row a field a line, or as cells";
    ToggleHistogram, "toggle_histogram", "Draw the column's values as a histogram, or put it away";
    ToggleRoute, "toggle_route", "Show where the row is held and the pages came from, or put it away";
    DetailDown, "detail_down", "Scroll the pane beside the rows down";
    DetailUp, "detail_up", "Scroll the pane beside the rows up";
    FilterByValue, "filter_by_value", "Scan for the rows with this value";
    CountByValue, "count_by_value", "Count the rows with this value";
    GroupByColumn, "group_by_column", "Count the table's rows by this field's values";
    ReadPartition, "read_partition", "Read the partition with this key";
    ReadNextRows, "read_next_rows", "Read the partition's rows after this one";
    ReadInOrder, "read_in_order", "Read on from this row in its table's order";
    EditCell, "edit_cell", "Edit the cell";
    StageEdit, "stage_edit", "Stage the value typed";
    DropEdit, "drop_edit", "Drop the value typed";
    SetNull, "set_null", "Give the field no value";
    UndoEdit, "undo_edit", "Undo the last staged edit";
    CommitEdits, "commit_edits", "Preview the staged edits";
    InsertRow, "insert_row", "Fill in a new row";
    CopyRow, "copy_row", "Fill in a copy of the row";
    DeleteRows, "delete_rows", "Preview deleting the selected rows";
    NextField, "next_field", "Next field";
    PreviousField, "previous_field", "Previous field";
    PreviewInsert, "preview_insert", "Preview the row's insert";
    ToggleReplace, "toggle_replace", "Replace a row that has the key, or refuse to";
    CloseForm, "close_form", "Drop the row being filled in";
    OpenDirectory, "open_directory", "Open the directory, or preview the object";
    LeaveDirectory, "leave_directory", "Go up to the directory this is in";
    NextSort, "next_sort", "Sort by the next column";
    ReverseSort, "reverse_sort", "Reverse the sort";
    ReadMore, "read_more", "Read more of a paused listing";
    PreviewDown, "preview_down", "Scroll the object down";
    PreviewUp, "preview_up", "Scroll the object up";
    ReadFurther, "read_further", "Read further into the object";
    ClosePreview, "close_preview", "Close the object, or clear the transfers that ended";
    ToggleMark, "toggle_mark", "Mark the entry, then the next";
    DropMarks, "drop_marks", "Drop every mark";
    Download, "download", "Download what is marked, or the entry";
    StartDownload, "start_download", "Start the download";
    CloseDownload, "close_download", "Put the download's path away";
    Export, "export", "Export the rows, or the bucket's listing, to a file";
    StartExport, "start_export", "Start the export";
    CloseExport, "close_export", "Put the export's path away";
    NextFormat, "next_format", "Export in the next format";
    Upload, "upload", "Upload a file or a directory here";
    StartUpload, "start_upload", "Preview the upload";
    CloseUpload, "close_upload", "Put the upload's path away";
    DeleteObjects, "delete_objects", "Preview deleting what is marked, or the entry";
    ToggleSidebar, "toggle_sidebar", "Show or hide the schema";
    FocusSidebar, "focus_sidebar", "Go to the schema";
    LeaveSidebar, "leave_sidebar", "Leave the schema";
    OpenEntry, "open_entry", "Open the table or the bucket";
    CountEntry, "count_entry", "Count the table's rows";
    UnfoldEntry, "unfold_entry", "Show what the table holds";
    FoldEntry, "fold_entry", "Hide what the table holds";
    ClearFilter, "clear_filter", "Clear the filter, or leave the schema";
    ScrollDown, "scroll_down", "Scroll down";
    ScrollUp, "scroll_up", "Scroll up";
    ScrollLeft, "scroll_left", "Scroll left";
    ScrollRight, "scroll_right", "Scroll right";
    NewTab, "new_tab", "Open a new tab";
    CloseTab, "close_tab", "Close the tab";
    RenameTab, "rename_tab", "Name the tab";
    KeepName, "keep_name", "Keep the tab's name";
    CloseRename, "close_rename", "Leave the tab's name as it was";
    NextTab, "next_tab", "Next tab";
    PreviousTab, "previous_tab", "Previous tab";
    OpenClusterTab, "open_cluster_tab", "Open a cluster tab";
    OpenLogTab, "open_log_tab", "Open the log";
    CycleLatency, "cycle_latency", "Move the tab's latency level on";
    OpenStatsTab, "open_stats_tab", "Open the cluster's figures";
    OpenRunningTab, "open_running_tab", "Open what the cluster is running";
    StopRunning, "stop_running", "Stop the scan or read under the cursor, once previewed";
    NextScreen, "next_screen", "Show the figures' next screen";
    PreviousScreen, "previous_screen", "Show the figures' previous screen";
    ShowScreen1, "show_screen_1", "Show the figures' screen 1";
    ShowScreen2, "show_screen_2", "Show the figures' screen 2";
    ShowScreen3, "show_screen_3", "Show the figures' screen 3";
    ShowScreen4, "show_screen_4", "Show the figures' screen 4";
    ShowScreen5, "show_screen_5", "Show the figures' screen 5";
    ShowScreen6, "show_screen_6", "Show the figures' screen 6";
    ShowScreen7, "show_screen_7", "Show the figures' screen 7";
    ShowScreen8, "show_screen_8", "Show the figures' screen 8";
    ShowScreen9, "show_screen_9", "Show the figures' screen 9";
    FillScreen, "fill_screen", "Show the chart on its own, or every one";
    ShorterWindow, "shorter_window", "Chart a shorter time";
    LongerWindow, "longer_window", "Chart a longer time";
    FreezeStats, "freeze_stats", "Freeze the figures, or let them move";
    StatsHelp, "stats_help", "Explain the figures, or stop";
    CloseStatsHelp, "close_stats_help", "Close the explanation, or the chart on its own";
    GrowPane, "grow_pane", "Grow the pane";
    ShrinkPane, "shrink_pane", "Shrink the pane";
    SplitBeside, "split_beside", "Hold a copy of these rows in a pane beside this one";
    SplitBelow, "split_below", "Hold a copy of these rows in a pane under this one";
    NextPane, "next_pane", "Go to the next pane";
    PreviousPane, "previous_pane", "Go to the previous pane";
    ClosePane, "close_pane", "Close the pane, its tab kept";
    CompareResults, "compare_results", "Mark what differs from the pane left last, or stop";
    ScrollTogether, "scroll_together", "Scroll with the pane left last, or stop";
    NextDifference, "next_difference", "Go to the next row that differs from the other pane's";
    PreviousDifference, "previous_difference", "Go to the last row before this that differs from the other pane's";
    ToggleWatch, "toggle_watch", "Run these rows' query again every 2s, or stop";
    OpenNotice, "open_notice", "Go to the tab where work ended last, out of sight";
    Quit, "quit", "Quit";
}

impl Action {
    /// Find an action by the name a config calls it by
    ///
    /// # Arguments
    ///
    /// * `name` - The name to look for
    pub fn named(name: &str) -> Option<Self> {
        Self::ALL
            .iter()
            .copied()
            .find(|action| action.name() == name)
    }
}

/// Where a key is pressed, which decides what it is bound to
///
/// Several are active at once, the innermost asked first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Context {
    /// The keys pressed so far begin a longer binding, whose next key is waited for
    Sequence,
    /// Every key is listed, over whatever they are pressed in
    Keys,
    /// The queries run are being searched, from the query box
    HistorySearch,
    /// The saved queries are listed
    Saved,
    /// The name to save a query under is being typed
    SaveQuery,
    /// The name a tab is given is being typed
    RenameTab,
    /// The sessions kept are listed
    Sessions,
    /// What a session is for is being typed
    DescribeSession,
    /// The themes are listed
    Themes,
    /// The palette is open, over whatever its actions are done to
    Palette,
    /// The menu of what can be done to a cell is open
    Menu,
    /// The query box is focused, and is empty or holds a query of the history as it was run
    History,
    /// The completion menu is open
    Completion,
    /// An operation is previewed, and the query box that sends it is focused
    Preview,
    /// The query box is focused
    QueryBox,
    /// A cell of an answer's rows is being edited
    CellEdit,
    /// A row to insert is being filled in
    Form,
    /// The path a download goes to is being typed
    Download,
    /// The path an export goes to is being typed
    Export,
    /// The path of what is to be uploaded is being typed
    Upload,
    /// The files about to be uploaded are previewed
    UploadPreview,
    /// The objects about to be deleted are previewed
    DeletePreview,
    /// The edits staged on an answer's rows, their deletes or a filled in row's insert are previewed
    EditPreview,
    /// Insert mode, outside the query box
    Insert,
    /// The tab shows an answer's rows
    Grid,
    /// The tab shows a bucket's tree
    Bucket,
    /// The tab shows a cluster
    ClusterTab,
    /// The tab shows the cluster's figures
    Stats,
    /// The tab lists what the cluster is running
    Running,
    /// A stop of one of those is previewed
    StopPreview,
    /// The schema's sidebar is focused, where a character is typed into its filter
    Sidebar,
    /// Anywhere outside the query box and insert mode
    Normal,
}

impl Context {
    /// Every context there is
    pub const ALL: &'static [Context] = &[
        Context::Sequence,
        Context::Keys,
        Context::HistorySearch,
        Context::Saved,
        Context::SaveQuery,
        Context::RenameTab,
        Context::Sessions,
        Context::DescribeSession,
        Context::Themes,
        Context::Palette,
        Context::Menu,
        Context::History,
        Context::Completion,
        Context::Preview,
        Context::QueryBox,
        Context::CellEdit,
        Context::Form,
        Context::Download,
        Context::Export,
        Context::Upload,
        Context::UploadPreview,
        Context::DeletePreview,
        Context::EditPreview,
        Context::Insert,
        Context::Grid,
        Context::Bucket,
        Context::ClusterTab,
        Context::Stats,
        Context::Running,
        Context::StopPreview,
        Context::Sidebar,
        Context::Normal,
    ];

    /// The name a config calls this context by
    pub fn name(self) -> &'static str {
        match self {
            Context::Sequence => "sequence",
            Context::Keys => "keys",
            Context::HistorySearch => "history_search",
            Context::Saved => "saved",
            Context::SaveQuery => "save_query",
            Context::RenameTab => "rename_tab",
            Context::Sessions => "sessions",
            Context::DescribeSession => "describe_session",
            Context::Themes => "themes",
            Context::Palette => "palette",
            Context::Menu => "menu",
            Context::History => "history",
            Context::Completion => "completion",
            Context::Preview => "preview",
            Context::QueryBox => "query_box",
            Context::CellEdit => "cell_edit",
            Context::Form => "form",
            Context::Download => "download",
            Context::Export => "export",
            Context::Upload => "upload",
            Context::UploadPreview => "upload_preview",
            Context::DeletePreview => "delete_preview",
            Context::EditPreview => "edit_preview",
            Context::Insert => "insert",
            Context::Grid => "grid",
            Context::Bucket => "bucket",
            Context::ClusterTab => "cluster_tab",
            Context::Stats => "stats",
            Context::Running => "running",
            Context::StopPreview => "stop_preview",
            Context::Sidebar => "sidebar",
            Context::Normal => "normal",
        }
    }

    /// Find a context by the name a config calls it by
    ///
    /// # Arguments
    ///
    /// * `name` - The name to look for
    pub fn named(name: &str) -> Option<Self> {
        Self::ALL
            .iter()
            .copied()
            .find(|context| context.name() == name)
    }

    /// The few actions that matter most here, the first the most, each with what the status bar calls it
    ///
    /// Their keys are the keymap's to say. One that is of a context outside this one is hinted here where it is how to go on.
    #[must_use]
    pub fn hints(self) -> &'static [(Action, &'static str)] {
        match self {
            Context::Sequence => &[(Action::CancelKeys, "forget")],
            Context::Keys => &[(Action::PageDown, "further"), (Action::PageUp, "back"), (Action::CloseKeys, "close")],
            Context::HistorySearch => &[(Action::UseQuery, "use"), (Action::SearchHistory, "next"), (Action::CloseSearch, "close")],
            Context::Saved => {
                &[(Action::RunSaved, "run"), (Action::EditSaved, "edit"), (Action::DeleteSaved, "delete"), (Action::CloseSaved, "close")]
            }
            Context::SaveQuery => &[(Action::KeepQuery, "save"), (Action::SwitchWhose, "whose"), (Action::CloseSave, "close")],
            Context::RenameTab => &[(Action::KeepName, "keep"), (Action::CloseRename, "leave")],
            Context::Sessions => &[
                (Action::ResumeSession, "resume"),
                (Action::DescribeSession, "describe"),
                (Action::DeleteSession, "delete"),
                (Action::CloseSessions, "close"),
            ],
            Context::DescribeSession => &[(Action::KeepDescription, "keep"), (Action::LeaveDescription, "leave")],
            Context::Themes => &[(Action::KeepTheme, "keep"), (Action::CloseThemes, "go back")],
            Context::Palette => &[(Action::ChooseFound, "choose"), (Action::ClosePalette, "close")],
            Context::Menu => &[(Action::ChooseItem, "choose"), (Action::CloseMenu, "close")],
            // its arrows are the query box's own but for where they go
            Context::History => &[],
            Context::Completion => {
                &[(Action::AcceptCompletion, "accept"), (Action::NextCompletion, "next"), (Action::CloseCompletions, "close")]
            }
            Context::Preview | Context::DeletePreview | Context::EditPreview => {
                &[(Action::SendPreviewed, "send"), (Action::ForgetPreview, "forget")]
            }
            Context::StopPreview => &[(Action::SendPreviewed, "stop it"), (Action::ForgetPreview, "forget")],
            Context::Running => &[(Action::StopRunning, "stop"), (Action::MoveDown, "down"), (Action::CloseTab, "close tab")],
            Context::UploadPreview => {
                &[(Action::SendPreviewed, "send"), (Action::ToggleReplace, "replace"), (Action::ForgetPreview, "forget")]
            }
            Context::QueryBox => &[
                (Action::RunQuery, "run"),
                (Action::ShowCompletions, "complete"),
                (Action::SearchHistory, "history"),
                (Action::OpenSaved, "saved"),
                (Action::LeaveQueryBox, "leave"),
            ],
            Context::CellEdit => &[(Action::StageEdit, "stage"), (Action::SetNull, "null"), (Action::DropEdit, "drop")],
            Context::Form => &[
                (Action::PreviewInsert, "preview"),
                (Action::NextField, "next field"),
                (Action::SetNull, "null"),
                (Action::ToggleReplace, "replace"),
                (Action::CloseForm, "drop"),
            ],
            Context::Download => {
                &[(Action::StartDownload, "download"), (Action::ToggleReplace, "replace"), (Action::CloseDownload, "close")]
            }
            Context::Export => &[
                (Action::StartExport, "export"),
                (Action::NextFormat, "format"),
                (Action::ToggleReplace, "replace"),
                (Action::CloseExport, "close"),
            ],
            Context::Upload => &[(Action::StartUpload, "preview"), (Action::ToggleReplace, "replace"), (Action::CloseUpload, "close")],
            Context::Insert => &[(Action::LeaveInsert, "leave")],
            Context::Grid => &[
                (Action::EditCell, "edit"),
                (Action::ToggleSelecting, "select"),
                (Action::CopyTsv, "copy"),
                (Action::OpenMenu, "menu"),
                (Action::ToggleDetail, "whole row"),
                (Action::SortColumn, "sort"),
                (Action::FocusQuery, "query"),
            ],
            Context::Bucket => &[
                (Action::OpenDirectory, "open"),
                (Action::LeaveDirectory, "up"),
                (Action::ToggleMark, "mark"),
                (Action::Download, "download"),
                (Action::Upload, "upload"),
                (Action::FocusQuery, "query"),
            ],
            Context::ClusterTab => &[
                (Action::FocusQuery, "operation"),
                (Action::ScrollDown, "scroll"),
                (Action::NewTab, "new tab"),
                (Action::CloseTab, "close tab"),
            ],
            Context::Stats => &[
                (Action::NextScreen, "next screen"),
                (Action::FreezeStats, "freeze"),
                (Action::LongerWindow, "longer"),
                (Action::StatsHelp, "explain"),
            ],
            Context::Sidebar => &[
                (Action::OpenEntry, "open"),
                (Action::CountEntry, "count"),
                (Action::UnfoldEntry, "unfold"),
                (Action::LeaveSidebar, "leave"),
            ],
            Context::Normal => &[
                (Action::FocusQuery, "query"),
                (Action::FocusSidebar, "schema"),
                (Action::OpenPalette, "find"),
                (Action::NewTab, "new tab"),
                (Action::Quit, "quit"),
            ],
        }
    }

    /// Whether a character pressed here is typed, into the query, a search, a name, a cell, a form, a path or a filter, unless it is bound
    pub(crate) fn types(self) -> bool {
        matches!(
            self,
            Context::Keys
                | Context::HistorySearch
                | Context::Saved
                | Context::SaveQuery
                | Context::RenameTab
                | Context::Sessions
                | Context::DescribeSession
                | Context::Themes
                | Context::Palette
                | Context::History
                | Context::Completion
                | Context::Preview
                | Context::QueryBox
                | Context::CellEdit
                | Context::Form
                | Context::Download
                | Context::Export
                | Context::Upload
                | Context::Sidebar
        )
    }
}

/// The keys that are written by a name rather than by the character they type
const NAMED_KEYS: &[(&str, KeyCode)] = &[
    ("space", KeyCode::Char(' ')),
    ("enter", KeyCode::Enter),
    ("tab", KeyCode::Tab),
    ("esc", KeyCode::Esc),
    ("backspace", KeyCode::Backspace),
    ("delete", KeyCode::Delete),
    ("insert", KeyCode::Insert),
    ("left", KeyCode::Left),
    ("right", KeyCode::Right),
    ("up", KeyCode::Up),
    ("down", KeyCode::Down),
    ("home", KeyCode::Home),
    ("end", KeyCode::End),
    ("pageup", KeyCode::PageUp),
    ("pagedown", KeyCode::PageDown),
];

/// How each modifier is written, long and short
const MODIFIERS: &[(&str, &str, KeyModifiers)] = &[
    ("ctrl-", "C-", KeyModifiers::CONTROL),
    ("alt-", "A-", KeyModifiers::ALT),
    ("shift-", "S-", KeyModifiers::SHIFT),
];

/// One key and what is held down with it
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Chord {
    /// The key
    code: KeyCode,
    /// The modifiers held, shift among them only where the key does not already say so
    modifiers: KeyModifiers,
}

impl Chord {
    /// The chord a key press is, however the terminal reported it
    ///
    /// # Arguments
    ///
    /// * `key` - The key that was pressed
    pub fn pressed(key: KeyEvent) -> Self {
        Self::normal(key.code, key.modifiers)
    }

    /// Build a chord in the one form its key can take
    ///
    /// # Arguments
    ///
    /// * `code` - The key
    /// * `modifiers` - What is held down with it
    fn normal(code: KeyCode, modifiers: KeyModifiers) -> Self {
        // only these three can be bound
        let mut modifiers =
            modifiers & (KeyModifiers::CONTROL | KeyModifiers::ALT | KeyModifiers::SHIFT);
        let code = match code {
            // terminals name shift and tab as a key of its own
            KeyCode::BackTab => {
                modifiers |= KeyModifiers::SHIFT;
                KeyCode::Tab
            }
            // a character's case already says whether shift was held, and control has no case
            KeyCode::Char(c) => {
                modifiers -= KeyModifiers::SHIFT;
                match modifiers.contains(KeyModifiers::CONTROL) {
                    true => KeyCode::Char(c.to_ascii_lowercase()),
                    false => KeyCode::Char(c),
                }
            }
            other => other,
        };
        Self { code, modifiers }
    }

    /// Read a chord as a config writes it, such as `x`, `ctrl-n`, `shift-tab` or `f5`
    ///
    /// # Arguments
    ///
    /// * `written` - The chord's text
    fn parse(written: &str) -> Result<Self, String> {
        let mut rest = written;
        let mut modifiers = KeyModifiers::NONE;
        // take modifiers off the front, leaving at least one character to be the key
        while let Some((left, modifier)) = MODIFIERS.iter().find_map(|(long, short, modifier)| {
            let left = rest
                .strip_prefix(long)
                .or_else(|| rest.strip_prefix(short))?;
            (!left.is_empty()).then_some((left, *modifier))
        }) {
            rest = left;
            modifiers |= modifier;
        }
        // a key is named, a function key, or the one character it types
        let mut characters = rest.chars();
        let code = if let Some((_, code)) = NAMED_KEYS.iter().find(|(name, _)| *name == rest) {
            *code
        } else if let (Some(c), None) = (characters.next(), characters.next()) {
            KeyCode::Char(c)
        } else if let Some(number) = function_key(rest) {
            KeyCode::F(number)
        } else {
            return Err(format!("there is no key '{rest}'"));
        };
        // shift changes the character, so it is the character that is written
        if matches!(code, KeyCode::Char(_)) && modifiers.contains(KeyModifiers::SHIFT) {
            return Err(format!(
                "'{written}' is written as the character shift makes, such as 'X'"
            ));
        }
        let chord = Self::normal(code, modifiers);
        // these three reach a program as another key, so a binding on one would never be pressed
        if chord.modifiers == KeyModifiers::CONTROL
            && let Some(sent) = match chord.code {
                KeyCode::Char('i') => Some("tab"),
                KeyCode::Char('m') => Some("enter"),
                KeyCode::Char('[') => Some("esc"),
                _ => None,
            }
        {
            return Err(format!("a terminal sends '{chord}' as '{sent}'"));
        }
        Ok(chord)
    }

    /// The character this chord types where text is taken, if it types one
    fn types(self) -> Option<char> {
        // control and alt held together are how some terminals report a third level character
        let control = self.modifiers.contains(KeyModifiers::CONTROL);
        let alt = self.modifiers.contains(KeyModifiers::ALT);
        match self.code {
            KeyCode::Char(c) if control == alt => Some(c),
            _ => None,
        }
    }
}

impl fmt::Display for Chord {
    /// Write this chord as a config does
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write to
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // the modifiers, by their long names
        for (long, _, modifier) in MODIFIERS {
            if self.modifiers.contains(*modifier) {
                f.write_str(long)?;
            }
        }
        // then the key, by its name if it has one
        match (
            NAMED_KEYS.iter().find(|(_, code)| *code == self.code),
            self.code,
        ) {
            (Some((name, _)), _) => f.write_str(name),
            (None, KeyCode::Char(c)) => write!(f, "{c}"),
            (None, KeyCode::F(number)) => write!(f, "f{number}"),
            (None, other) => write!(f, "{other:?}"),
        }
    }
}

/// The number of a function key written as `f1` to `f24`, if it is one
///
/// # Arguments
///
/// * `written` - The key's text
fn function_key(written: &str) -> Option<u8> {
    written
        .strip_prefix('f')?
        .parse()
        .ok()
        .filter(|number| (1..=24).contains(number))
}

/// Write chords as a config does, a space between them
///
/// # Arguments
///
/// * `keys` - The chords, in the order they are pressed
pub fn written(keys: &[Chord]) -> String {
    keys.iter()
        .map(Chord::to_string)
        .collect::<Vec<_>>()
        .join(" ")
}

/// Whether two bindings cannot both be reached: they are the same keys, or one begins the other
///
/// # Arguments
///
/// * `a` - One binding's keys
/// * `b` - The other's
fn overlap(a: &[Chord], b: &[Chord]) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

/// A set of bindings to start from
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Preset {
    /// Vim's motions and Helix's selections
    #[default]
    Vim,
    /// Arrows and control keys, for a user of neither
    Plain,
}

/// A preset's keys for one action in one context
type PresetBinding = (Context, Action, &'static [&'static str]);

/// The bindings every preset has
const SHARED: &[PresetBinding] = &[
    (Context::Sequence, Action::CancelKeys, &["esc"]),
    // the key that lists them all, wherever a sequence is not waiting; `?` where it is not typed
    (Context::HistorySearch, Action::ShowKeys, &["f1"]),
    (Context::Saved, Action::ShowKeys, &["f1"]),
    (Context::SaveQuery, Action::ShowKeys, &["f1"]),
    (Context::RenameTab, Action::ShowKeys, &["f1"]),
    (Context::Sessions, Action::ShowKeys, &["f1"]),
    (Context::DescribeSession, Action::ShowKeys, &["f1"]),
    (Context::Themes, Action::ShowKeys, &["f1"]),
    (Context::Palette, Action::ShowKeys, &["f1"]),
    (Context::Menu, Action::ShowKeys, &["?", "f1"]),
    (Context::QueryBox, Action::ShowKeys, &["f1"]),
    (Context::CellEdit, Action::ShowKeys, &["f1"]),
    (Context::Form, Action::ShowKeys, &["f1"]),
    (Context::Download, Action::ShowKeys, &["f1"]),
    (Context::Export, Action::ShowKeys, &["f1"]),
    (Context::Upload, Action::ShowKeys, &["f1"]),
    (Context::Insert, Action::ShowKeys, &["f1"]),
    (Context::Sidebar, Action::ShowKeys, &["f1"]),
    (Context::Normal, Action::ShowKeys, &["?", "f1"]),
    (Context::Keys, Action::CloseKeys, &["esc", "ctrl-c", "f1"]),
    (Context::Keys, Action::MoveDown, &["down", "ctrl-n"]),
    (Context::Keys, Action::MoveUp, &["up", "ctrl-p"]),
    (Context::Keys, Action::PageDown, &["pagedown"]),
    (Context::Keys, Action::PageUp, &["pageup"]),
    (Context::Keys, Action::DeleteBefore, &["backspace"]),
    (Context::Keys, Action::DeleteAt, &["delete"]),
    (Context::Keys, Action::CursorLeft, &["left"]),
    (Context::Keys, Action::CursorRight, &["right"]),
    (Context::Keys, Action::CursorStart, &["home"]),
    (Context::Keys, Action::CursorEnd, &["end"]),
    (
        Context::Completion,
        Action::NextCompletion,
        &["tab", "down", "ctrl-n"],
    ),
    (
        Context::Completion,
        Action::PreviousCompletion,
        &["shift-tab", "up", "ctrl-p"],
    ),
    (Context::Completion, Action::AcceptCompletion, &["enter"]),
    (
        Context::Completion,
        Action::CloseCompletions,
        &["esc", "ctrl-c"],
    ),
    (Context::HistorySearch, Action::UseQuery, &["enter"]),
    (Context::HistorySearch, Action::CloseSearch, &["esc", "ctrl-c"]),
    (Context::HistorySearch, Action::SearchHistory, &["ctrl-r"]),
    (Context::HistorySearch, Action::MoveDown, &["down", "ctrl-n"]),
    (Context::HistorySearch, Action::MoveUp, &["up", "ctrl-p"]),
    (Context::HistorySearch, Action::DeleteBefore, &["backspace"]),
    (Context::HistorySearch, Action::DeleteAt, &["delete"]),
    (Context::HistorySearch, Action::CursorLeft, &["left"]),
    (Context::HistorySearch, Action::CursorRight, &["right"]),
    (Context::HistorySearch, Action::CursorStart, &["home"]),
    (Context::HistorySearch, Action::CursorEnd, &["end"]),
    (Context::Saved, Action::RunSaved, &["enter"]),
    (Context::Saved, Action::EditSaved, &["tab"]),
    (Context::Saved, Action::DeleteSaved, &["ctrl-d"]),
    (Context::Saved, Action::CloseSaved, &["esc", "ctrl-c"]),
    (Context::Saved, Action::MoveDown, &["down", "ctrl-n"]),
    (Context::Saved, Action::MoveUp, &["up", "ctrl-p"]),
    (Context::Saved, Action::DeleteBefore, &["backspace"]),
    (Context::Saved, Action::DeleteAt, &["delete"]),
    (Context::Saved, Action::CursorLeft, &["left"]),
    (Context::Saved, Action::CursorRight, &["right"]),
    (Context::Saved, Action::CursorStart, &["home"]),
    (Context::Saved, Action::CursorEnd, &["end"]),
    (Context::SaveQuery, Action::KeepQuery, &["enter"]),
    (Context::SaveQuery, Action::SwitchWhose, &["tab"]),
    (Context::SaveQuery, Action::CloseSave, &["esc", "ctrl-c"]),
    (Context::SaveQuery, Action::DeleteBefore, &["backspace"]),
    (Context::SaveQuery, Action::DeleteAt, &["delete"]),
    (Context::SaveQuery, Action::CursorLeft, &["left"]),
    (Context::SaveQuery, Action::CursorRight, &["right"]),
    (Context::SaveQuery, Action::CursorStart, &["home"]),
    (Context::SaveQuery, Action::CursorEnd, &["end"]),
    (Context::RenameTab, Action::KeepName, &["enter"]),
    (Context::RenameTab, Action::CloseRename, &["esc", "ctrl-c"]),
    (Context::RenameTab, Action::DeleteBefore, &["backspace"]),
    (Context::RenameTab, Action::DeleteAt, &["delete"]),
    (Context::RenameTab, Action::CursorLeft, &["left"]),
    (Context::RenameTab, Action::CursorRight, &["right"]),
    (Context::RenameTab, Action::CursorStart, &["home"]),
    (Context::RenameTab, Action::CursorEnd, &["end"]),
    (Context::Sessions, Action::ResumeSession, &["enter"]),
    (Context::Sessions, Action::DescribeSession, &["ctrl-e"]),
    (Context::Sessions, Action::DeleteSession, &["ctrl-d"]),
    (Context::Sessions, Action::CloseSessions, &["esc", "ctrl-c"]),
    (Context::Sessions, Action::MoveDown, &["down", "ctrl-n"]),
    (Context::Sessions, Action::MoveUp, &["up", "ctrl-p"]),
    (Context::Sessions, Action::DeleteBefore, &["backspace"]),
    (Context::Sessions, Action::DeleteAt, &["delete"]),
    (Context::Sessions, Action::CursorLeft, &["left"]),
    (Context::Sessions, Action::CursorRight, &["right"]),
    (Context::Sessions, Action::CursorStart, &["home"]),
    (Context::Sessions, Action::CursorEnd, &["end"]),
    (Context::DescribeSession, Action::KeepDescription, &["enter"]),
    (Context::DescribeSession, Action::LeaveDescription, &["esc", "ctrl-c"]),
    (Context::DescribeSession, Action::DeleteBefore, &["backspace"]),
    (Context::DescribeSession, Action::DeleteAt, &["delete"]),
    (Context::DescribeSession, Action::CursorLeft, &["left"]),
    (Context::DescribeSession, Action::CursorRight, &["right"]),
    (Context::DescribeSession, Action::CursorStart, &["home"]),
    (Context::DescribeSession, Action::CursorEnd, &["end"]),
    (Context::Themes, Action::KeepTheme, &["enter"]),
    (Context::Themes, Action::CloseThemes, &["esc", "ctrl-c"]),
    (Context::Themes, Action::MoveDown, &["down", "ctrl-n"]),
    (Context::Themes, Action::MoveUp, &["up", "ctrl-p"]),
    (Context::Themes, Action::DeleteBefore, &["backspace"]),
    (Context::Themes, Action::DeleteAt, &["delete"]),
    (Context::Themes, Action::CursorLeft, &["left"]),
    (Context::Themes, Action::CursorRight, &["right"]),
    (Context::Themes, Action::CursorStart, &["home"]),
    (Context::Themes, Action::CursorEnd, &["end"]),
    (Context::Palette, Action::ChooseFound, &["enter"]),
    (Context::Palette, Action::ClosePalette, &["esc", "ctrl-c"]),
    (Context::Palette, Action::MoveDown, &["down", "ctrl-n"]),
    (Context::Palette, Action::MoveUp, &["up", "ctrl-p"]),
    (Context::Palette, Action::DeleteBefore, &["backspace"]),
    (Context::Palette, Action::DeleteAt, &["delete"]),
    (Context::Palette, Action::CursorLeft, &["left"]),
    (Context::Palette, Action::CursorRight, &["right"]),
    (Context::Palette, Action::CursorStart, &["home"]),
    (Context::Palette, Action::CursorEnd, &["end"]),
    (Context::Menu, Action::ChooseItem, &["enter"]),
    (Context::Menu, Action::CloseMenu, &["esc", "ctrl-c"]),
    (Context::Menu, Action::MoveDown, &["down", "ctrl-n", "j"]),
    (Context::Menu, Action::MoveUp, &["up", "ctrl-p", "k"]),
    // one key opens it wherever there is anything to do, but over what is open under the query box
    (Context::QueryBox, Action::OpenPalette, &["ctrl-k"]),
    (Context::CellEdit, Action::OpenPalette, &["ctrl-k"]),
    (Context::Form, Action::OpenPalette, &["ctrl-k"]),
    (Context::Download, Action::OpenPalette, &["ctrl-k"]),
    (Context::Export, Action::OpenPalette, &["ctrl-k"]),
    (Context::Upload, Action::OpenPalette, &["ctrl-k"]),
    (Context::Insert, Action::OpenPalette, &["ctrl-k"]),
    (Context::Sidebar, Action::OpenPalette, &["ctrl-k"]),
    (Context::Normal, Action::OpenPalette, &["ctrl-k", "space ?"]),
    (Context::History, Action::PreviousQuery, &["up"]),
    (Context::History, Action::NextQuery, &["down"]),
    (Context::Preview, Action::SendPreviewed, &["enter"]),
    (Context::Preview, Action::ForgetPreview, &["esc"]),
    (Context::QueryBox, Action::RunQuery, &["enter"]),
    (Context::QueryBox, Action::DeleteBefore, &["backspace"]),
    (Context::QueryBox, Action::DeleteAt, &["delete"]),
    (Context::QueryBox, Action::CursorLeft, &["left"]),
    (Context::QueryBox, Action::CursorRight, &["right"]),
    (Context::QueryBox, Action::CursorStart, &["home"]),
    (Context::QueryBox, Action::CursorEnd, &["end"]),
    (Context::QueryBox, Action::WordLeft, &["ctrl-left", "alt-left", "alt-b"]),
    (Context::QueryBox, Action::WordRight, &["ctrl-right", "alt-right", "alt-f"]),
    (Context::QueryBox, Action::DeleteWordBefore, &["ctrl-w", "alt-backspace", "ctrl-backspace"]),
    (Context::QueryBox, Action::DeleteWordAt, &["alt-d", "ctrl-delete", "alt-delete"]),
    // most terminals send shift and enter as enter alone, so it is not one of these
    (Context::QueryBox, Action::NewLine, &["alt-enter", "ctrl-j"]),
    (Context::QueryBox, Action::UndoQuery, &["ctrl-z"]),
    (Context::QueryBox, Action::RedoQuery, &["ctrl-y"]),
    (Context::QueryBox, Action::EditQuery, &["ctrl-g"]),
    (Context::QueryBox, Action::ShowCompletions, &["ctrl-space"]),
    (Context::QueryBox, Action::ApplyFix, &["tab"]),
    (Context::QueryBox, Action::Cancel, &["ctrl-c"]),
    (Context::QueryBox, Action::PreviousQuery, &["up"]),
    (Context::QueryBox, Action::NextQuery, &["down"]),
    (Context::QueryBox, Action::SearchHistory, &["ctrl-r"]),
    (Context::QueryBox, Action::OpenSaved, &["ctrl-o"]),
    (Context::QueryBox, Action::SaveQuery, &["ctrl-s"]),
    (Context::QueryBox, Action::LeaveQueryBox, &["esc"]),
    (Context::CellEdit, Action::StageEdit, &["enter"]),
    (Context::CellEdit, Action::DropEdit, &["esc", "ctrl-c"]),
    (Context::CellEdit, Action::SetNull, &["ctrl-n"]),
    (Context::CellEdit, Action::DeleteBefore, &["backspace"]),
    (Context::CellEdit, Action::DeleteAt, &["delete"]),
    (Context::CellEdit, Action::CursorLeft, &["left"]),
    (Context::CellEdit, Action::CursorRight, &["right"]),
    (Context::CellEdit, Action::CursorStart, &["home"]),
    (Context::CellEdit, Action::CursorEnd, &["end"]),
    (Context::Form, Action::PreviewInsert, &["enter"]),
    (Context::Form, Action::NextField, &["tab", "down"]),
    (Context::Form, Action::PreviousField, &["shift-tab", "up"]),
    (Context::Form, Action::SetNull, &["ctrl-n"]),
    (Context::Form, Action::ToggleReplace, &["ctrl-r"]),
    (Context::Form, Action::CloseForm, &["esc"]),
    (Context::Form, Action::Cancel, &["ctrl-c"]),
    (Context::Form, Action::DeleteBefore, &["backspace"]),
    (Context::Form, Action::DeleteAt, &["delete"]),
    (Context::Form, Action::CursorLeft, &["left"]),
    (Context::Form, Action::CursorRight, &["right"]),
    (Context::Form, Action::CursorStart, &["home"]),
    (Context::Form, Action::CursorEnd, &["end"]),
    (Context::Download, Action::StartDownload, &["enter"]),
    (Context::Download, Action::CloseDownload, &["esc", "ctrl-c"]),
    (Context::Download, Action::ToggleReplace, &["ctrl-r"]),
    (Context::Download, Action::DeleteBefore, &["backspace"]),
    (Context::Download, Action::DeleteAt, &["delete"]),
    (Context::Download, Action::CursorLeft, &["left"]),
    (Context::Download, Action::CursorRight, &["right"]),
    (Context::Download, Action::CursorStart, &["home"]),
    (Context::Download, Action::CursorEnd, &["end"]),
    (Context::Export, Action::StartExport, &["enter"]),
    (Context::Export, Action::CloseExport, &["esc", "ctrl-c"]),
    (Context::Export, Action::NextFormat, &["tab"]),
    (Context::Export, Action::ToggleReplace, &["ctrl-r"]),
    (Context::Export, Action::DeleteBefore, &["backspace"]),
    (Context::Export, Action::DeleteAt, &["delete"]),
    (Context::Export, Action::CursorLeft, &["left"]),
    (Context::Export, Action::CursorRight, &["right"]),
    (Context::Export, Action::CursorStart, &["home"]),
    (Context::Export, Action::CursorEnd, &["end"]),
    (Context::Upload, Action::StartUpload, &["enter"]),
    (Context::Upload, Action::CloseUpload, &["esc", "ctrl-c"]),
    (Context::Upload, Action::ToggleReplace, &["ctrl-r"]),
    (Context::Upload, Action::DeleteBefore, &["backspace"]),
    (Context::Upload, Action::DeleteAt, &["delete"]),
    (Context::Upload, Action::CursorLeft, &["left"]),
    (Context::Upload, Action::CursorRight, &["right"]),
    (Context::Upload, Action::CursorStart, &["home"]),
    (Context::Upload, Action::CursorEnd, &["end"]),
    (Context::UploadPreview, Action::SendPreviewed, &["enter"]),
    (Context::UploadPreview, Action::ForgetPreview, &["esc", "ctrl-c"]),
    (Context::UploadPreview, Action::ToggleReplace, &["ctrl-r"]),
    (Context::DeletePreview, Action::SendPreviewed, &["enter"]),
    (Context::DeletePreview, Action::ForgetPreview, &["esc", "ctrl-c"]),
    (Context::StopPreview, Action::SendPreviewed, &["enter"]),
    (Context::StopPreview, Action::ForgetPreview, &["esc", "ctrl-c"]),
    (Context::EditPreview, Action::SendPreviewed, &["enter"]),
    (Context::EditPreview, Action::ForgetPreview, &["esc"]),
    (Context::Insert, Action::LeaveInsert, &["esc"]),
    (Context::Insert, Action::Cancel, &["ctrl-c"]),
    (Context::Grid, Action::ClearSelection, &["esc"]),
    // no key of their own, but the grid is where they are done: the palette and a cell's menu do them, and a user may bind them
    (Context::Grid, Action::CopyCsv, &[]),
    (Context::Grid, Action::CopyJson, &[]),
    (Context::Grid, Action::CopyInserts, &[]),
    (Context::Bucket, Action::ClosePreview, &["esc"]),
    (Context::ClusterTab, Action::ForgetPreview, &["esc"]),
    // the keys of `shoaladm stats`, whichever the preset, since it is the same view, but for `f1`, which lists the keys everywhere
    (Context::Stats, Action::NextScreen, &["tab"]),
    (Context::Stats, Action::PreviousScreen, &["shift-tab"]),
    (Context::Stats, Action::ShowScreen1, &["1"]),
    (Context::Stats, Action::ShowScreen2, &["2"]),
    (Context::Stats, Action::ShowScreen3, &["3"]),
    (Context::Stats, Action::ShowScreen4, &["4"]),
    (Context::Stats, Action::ShowScreen5, &["5"]),
    (Context::Stats, Action::ShowScreen6, &["6"]),
    (Context::Stats, Action::ShowScreen7, &["7"]),
    (Context::Stats, Action::ShowScreen8, &["8"]),
    (Context::Stats, Action::ShowScreen9, &["9"]),
    (Context::Stats, Action::MoveLeft, &["left", "h"]),
    (Context::Stats, Action::MoveUp, &["up", "k"]),
    (Context::Stats, Action::MoveDown, &["down", "j"]),
    (Context::Stats, Action::MoveRight, &["right", "l"]),
    (Context::Stats, Action::PageUp, &["pageup"]),
    (Context::Stats, Action::PageDown, &["pagedown"]),
    (Context::Stats, Action::GoToStart, &["home"]),
    (Context::Stats, Action::GoToEnd, &["end"]),
    (Context::Stats, Action::FillScreen, &["space f"]),
    (Context::Stats, Action::ShorterWindow, &["[", "-"]),
    (Context::Stats, Action::LongerWindow, &["]", "+", "="]),
    (Context::Stats, Action::FreezeStats, &["p"]),
    (Context::Stats, Action::StatsHelp, &["?"]),
    (Context::Stats, Action::CloseStatsHelp, &["esc"]),
    (Context::Sidebar, Action::MoveDown, &["down"]),
    (Context::Sidebar, Action::MoveUp, &["up"]),
    (Context::Sidebar, Action::UnfoldEntry, &["right"]),
    (Context::Sidebar, Action::FoldEntry, &["left"]),
    (Context::Sidebar, Action::OpenEntry, &["enter"]),
    (Context::Sidebar, Action::CountEntry, &["ctrl-t"]),
    (Context::Sidebar, Action::DeleteBefore, &["backspace"]),
    (Context::Sidebar, Action::ClearFilter, &["esc"]),
    (Context::Sidebar, Action::LeaveSidebar, &["tab"]),
    (Context::Sidebar, Action::Cancel, &["ctrl-c"]),
    (Context::Normal, Action::Cancel, &["ctrl-c"]),
    (Context::Normal, Action::FocusQuery, &["space q"]),
    (Context::Normal, Action::ClearQuery, &["space w"]),
    (Context::Normal, Action::NewTab, &["space t"]),
    (Context::Normal, Action::CloseTab, &["space p"]),
    // tmux's own key for it
    (Context::Normal, Action::RenameTab, &["space ,"]),
    (Context::Normal, Action::OpenClusterTab, &["space c"]),
    (Context::Normal, Action::OpenSaved, &["space g"]),
    (Context::Normal, Action::OpenSessions, &["space u"]),
    (Context::Normal, Action::OpenThemes, &["space a"]),
    (Context::Normal, Action::OpenLogTab, &["space l"]),
    (Context::Normal, Action::CycleLatency, &["space L"]),
    (Context::Normal, Action::OpenNotice, &["space j"]),
    (Context::Normal, Action::ToggleSidebar, &["space b"]),
    (Context::Normal, Action::FocusSidebar, &["tab"]),
    (Context::Normal, Action::GrowPane, &["]"]),
    (Context::Normal, Action::ShrinkPane, &["["]),
];

/// What the vim preset binds beside the shared bindings
const VIM: &[PresetBinding] = &[
    (Context::Running, Action::MoveDown, &["j", "down"]),
    (Context::Running, Action::MoveUp, &["k", "up"]),
    (Context::Running, Action::PageDown, &["ctrl-f", "pagedown"]),
    (Context::Running, Action::PageUp, &["ctrl-b", "pageup"]),
    (Context::Running, Action::GoToEnd, &["G", "g e"]),
    (Context::Running, Action::GoToStart, &["g g"]),
    (Context::Running, Action::StopRunning, &["d"]),
    (Context::Grid, Action::MoveDown, &["j", "down"]),
    (Context::Grid, Action::MoveUp, &["k", "up"]),
    (Context::Grid, Action::MoveLeft, &["h", "left"]),
    (Context::Grid, Action::MoveRight, &["l", "right"]),
    (Context::Grid, Action::PageDown, &["ctrl-f", "pagedown"]),
    (Context::Grid, Action::PageUp, &["ctrl-b", "pageup"]),
    (Context::Grid, Action::GoToEnd, &["G", "g e"]),
    (Context::Grid, Action::GoToStart, &["g g"]),
    (Context::Grid, Action::ToggleSelecting, &["v"]),
    (Context::Grid, Action::SelectRow, &["x"]),
    (Context::Grid, Action::WidenToRows, &["X"]),
    (Context::Grid, Action::SelectColumn, &["C"]),
    (Context::Grid, Action::SelectAll, &["%"]),
    (Context::Grid, Action::DropSelection, &[";"]),
    (Context::Grid, Action::SwapEnds, &["alt-;"]),
    (Context::Grid, Action::CopyTsv, &["y"]),
    (Context::Grid, Action::SortColumn, &["s"]),
    (Context::Grid, Action::OpenMenu, &["m"]),
    (Context::Grid, Action::ToggleDetail, &["r"]),
    (Context::Grid, Action::ToggleExpanded, &["R"]),
    (Context::Grid, Action::ToggleHistogram, &["H"]),
    (Context::Grid, Action::ToggleRoute, &["t"]),
    (Context::Grid, Action::DetailDown, &["J"]),
    (Context::Grid, Action::DetailUp, &["K"]),
    (Context::Grid, Action::FilterByValue, &["f f"]),
    (Context::Grid, Action::CountByValue, &["f c"]),
    (Context::Grid, Action::GroupByColumn, &["f h"]),
    (Context::Grid, Action::ReadPartition, &["f p"]),
    (Context::Grid, Action::ReadNextRows, &["f n"]),
    (Context::Grid, Action::ReadInOrder, &["f o"]),
    (Context::Grid, Action::EditCell, &["i", "enter"]),
    (Context::Grid, Action::UndoEdit, &["u"]),
    (Context::Grid, Action::CommitEdits, &["w"]),
    (Context::Grid, Action::CopyRow, &["O"]),
    (Context::Grid, Action::DeleteRows, &["d"]),
    (Context::Grid, Action::Export, &["E"]),
    (Context::Grid, Action::CompareResults, &["D"]),
    (Context::Grid, Action::ScrollTogether, &["T"]),
    (Context::Grid, Action::NextDifference, &["}"]),
    (Context::Grid, Action::PreviousDifference, &["{"]),
    (Context::Grid, Action::ToggleWatch, &["W"]),
    (Context::Bucket, Action::MoveDown, &["j", "down"]),
    (Context::Bucket, Action::MoveUp, &["k", "up"]),
    (Context::Bucket, Action::OpenDirectory, &["enter", "l", "right"]),
    (Context::Bucket, Action::LeaveDirectory, &["h", "left", "backspace"]),
    (Context::Bucket, Action::NextSort, &["s"]),
    (Context::Bucket, Action::ReverseSort, &["S"]),
    (Context::Bucket, Action::ReadMore, &["m"]),
    (Context::Bucket, Action::PreviewDown, &["J", "pagedown"]),
    (Context::Bucket, Action::PreviewUp, &["K", "pageup"]),
    (Context::Bucket, Action::ReadFurther, &["f"]),
    (Context::Bucket, Action::ToggleMark, &["x"]),
    (Context::Bucket, Action::DropMarks, &["X"]),
    (Context::Bucket, Action::Download, &["D"]),
    (Context::Bucket, Action::Upload, &["U"]),
    (Context::Bucket, Action::DeleteObjects, &["d"]),
    (Context::Bucket, Action::Export, &["E"]),
    (Context::Normal, Action::InsertRow, &["o"]),
    (Context::Normal, Action::ScrollDown, &["j", "down"]),
    (Context::Normal, Action::ScrollUp, &["k", "up"]),
    (Context::Normal, Action::ScrollLeft, &["h", "left"]),
    (Context::Normal, Action::ScrollRight, &["l", "right"]),
    (Context::Normal, Action::EnterInsert, &["i"]),
    (Context::Normal, Action::NewTab, &["n", "+", "="]),
    (Context::Normal, Action::CloseTab, &["-"]),
    (Context::Normal, Action::NextTab, &["g n"]),
    (Context::Normal, Action::PreviousTab, &["g p"]),
    (Context::Normal, Action::OpenStatsTab, &["space s"]),
    (Context::Normal, Action::OpenRunningTab, &["space o"]),
    // vim's own keys for its windows
    (Context::Normal, Action::SplitBeside, &["ctrl-w v"]),
    (Context::Normal, Action::SplitBelow, &["ctrl-w s"]),
    (Context::Normal, Action::NextPane, &["ctrl-w w"]),
    (Context::Normal, Action::PreviousPane, &["ctrl-w W"]),
    (Context::Normal, Action::ClosePane, &["ctrl-w q"]),
    (Context::Normal, Action::Quit, &["q"]),
];

/// What the plain preset binds beside the shared bindings
const PLAIN: &[PresetBinding] = &[
    (Context::Running, Action::MoveDown, &["down"]),
    (Context::Running, Action::MoveUp, &["up"]),
    (Context::Running, Action::PageDown, &["pagedown"]),
    (Context::Running, Action::PageUp, &["pageup"]),
    (Context::Running, Action::GoToEnd, &["ctrl-end"]),
    (Context::Running, Action::GoToStart, &["ctrl-home"]),
    (Context::Running, Action::StopRunning, &["delete"]),
    (Context::Grid, Action::MoveDown, &["down"]),
    (Context::Grid, Action::MoveUp, &["up"]),
    (Context::Grid, Action::MoveLeft, &["left"]),
    (Context::Grid, Action::MoveRight, &["right"]),
    (Context::Grid, Action::PageDown, &["pagedown"]),
    (Context::Grid, Action::PageUp, &["pageup"]),
    (Context::Grid, Action::GoToEnd, &["ctrl-end"]),
    (Context::Grid, Action::GoToStart, &["ctrl-home"]),
    (Context::Grid, Action::ToggleSelecting, &["space v"]),
    (Context::Grid, Action::SelectRow, &["space r"]),
    (Context::Grid, Action::WidenToRows, &["space R"]),
    (Context::Grid, Action::SelectColumn, &["space o"]),
    (Context::Grid, Action::SelectAll, &["ctrl-a"]),
    (Context::Grid, Action::DropSelection, &["space d"]),
    (Context::Grid, Action::SwapEnds, &["space e"]),
    (Context::Grid, Action::CopyTsv, &["space y"]),
    (Context::Grid, Action::SortColumn, &["space s"]),
    (Context::Grid, Action::OpenMenu, &["space m"]),
    (Context::Grid, Action::ToggleDetail, &["space i"]),
    (Context::Grid, Action::ToggleExpanded, &["space x"]),
    (Context::Grid, Action::ToggleHistogram, &["space h"]),
    (Context::Grid, Action::ToggleRoute, &["space n"]),
    (Context::Grid, Action::DetailDown, &["alt-down"]),
    (Context::Grid, Action::DetailUp, &["alt-up"]),
    (Context::Grid, Action::FilterByValue, &["space f f"]),
    (Context::Grid, Action::CountByValue, &["space f c"]),
    (Context::Grid, Action::GroupByColumn, &["space f h"]),
    (Context::Grid, Action::ReadPartition, &["space f p"]),
    (Context::Grid, Action::ReadNextRows, &["space f n"]),
    (Context::Grid, Action::ReadInOrder, &["space f o"]),
    (Context::Grid, Action::EditCell, &["enter", "f2"]),
    (Context::Grid, Action::UndoEdit, &["ctrl-z"]),
    (Context::Grid, Action::CommitEdits, &["ctrl-s"]),
    (Context::Grid, Action::CopyRow, &["ctrl-d"]),
    (Context::Grid, Action::DeleteRows, &["delete"]),
    (Context::Grid, Action::Export, &["ctrl-e"]),
    (Context::Grid, Action::CompareResults, &["space ="]),
    (Context::Grid, Action::ScrollTogether, &["space T"]),
    (Context::Grid, Action::NextDifference, &["f7"]),
    (Context::Grid, Action::PreviousDifference, &["shift-f7"]),
    (Context::Grid, Action::ToggleWatch, &["space W"]),
    (Context::Bucket, Action::MoveDown, &["down"]),
    (Context::Bucket, Action::MoveUp, &["up"]),
    (Context::Bucket, Action::OpenDirectory, &["enter", "right"]),
    (Context::Bucket, Action::LeaveDirectory, &["left", "backspace"]),
    (Context::Bucket, Action::NextSort, &["space s"]),
    (Context::Bucket, Action::ReverseSort, &["space r"]),
    (Context::Bucket, Action::ReadMore, &["space m"]),
    (Context::Bucket, Action::PreviewDown, &["pagedown"]),
    (Context::Bucket, Action::PreviewUp, &["pageup"]),
    (Context::Bucket, Action::ReadFurther, &["space f"]),
    (Context::Bucket, Action::ToggleMark, &["space x"]),
    (Context::Bucket, Action::DropMarks, &["space X"]),
    (Context::Bucket, Action::Download, &["ctrl-d"]),
    (Context::Bucket, Action::Upload, &["ctrl-u"]),
    (Context::Bucket, Action::DeleteObjects, &["delete"]),
    (Context::Bucket, Action::Export, &["ctrl-e"]),
    (Context::Normal, Action::InsertRow, &["ctrl-n"]),
    (Context::Normal, Action::ScrollDown, &["down"]),
    (Context::Normal, Action::ScrollUp, &["up"]),
    (Context::Normal, Action::ScrollLeft, &["left"]),
    (Context::Normal, Action::ScrollRight, &["right"]),
    (Context::Normal, Action::EnterInsert, &["insert"]),
    (Context::Normal, Action::NewTab, &["ctrl-t"]),
    (Context::Normal, Action::CloseTab, &["ctrl-w"]),
    (Context::Normal, Action::NextTab, &["ctrl-pagedown"]),
    (Context::Normal, Action::PreviousTab, &["ctrl-pageup"]),
    // `space s` sorts a bucket here
    (Context::Normal, Action::OpenStatsTab, &["space S"]),
    // and `space o` selects a column
    (Context::Normal, Action::OpenRunningTab, &["space O"]),
    (Context::Normal, Action::SplitBeside, &["space |"]),
    (Context::Normal, Action::SplitBelow, &["space -"]),
    (Context::Normal, Action::NextPane, &["f6"]),
    (Context::Normal, Action::PreviousPane, &["shift-f6"]),
    (Context::Normal, Action::ClosePane, &["space k"]),
    (Context::Normal, Action::Quit, &["ctrl-q"]),
];

/// A user's own keys, as a config writes them
///
/// ```yaml
/// preset: vim
/// bindings:
///   grid:
///     select_row: [x, V]
///   normal:
///     quit: []
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct KeysConfig {
    /// The bindings to start from; the default preset, or whatever these keys are laid over, if absent
    pub preset: Option<Preset>,
    /// The keys of each action of each context, in place of all the preset gave that action there
    pub bindings: BTreeMap<String, BTreeMap<String, Vec<String>>>,
}

/// Why a user's keys were refused
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeymapError {
    /// No context has this name
    UnknownContext(String),
    /// No action has this name
    UnknownAction {
        /// The context it was bound in
        context: Context,
        /// The name
        name: String,
    },
    /// Keys that cannot be bound
    BadKeys {
        /// The context they were bound in
        context: Context,
        /// The action they were bound to
        action: Action,
        /// The keys as written
        keys: String,
        /// Why they cannot be
        why: String,
    },
    /// Two actions of one context whose keys cannot both be reached
    Conflict {
        /// The context
        context: Context,
        /// The action bound first, and its keys
        first: (Action, String),
        /// The action bound second, and its keys
        second: (Action, String),
    },
}

impl fmt::Display for KeymapError {
    /// Say what was refused, naming it as the config does
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write to
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            KeymapError::UnknownContext(name) => write!(f, "keys: there is no context '{name}'"),
            KeymapError::UnknownAction { context, name } => {
                write!(f, "keys: {}: there is no action '{name}'", context.name())
            }
            KeymapError::BadKeys {
                context,
                action,
                keys,
                why,
            } => {
                write!(
                    f,
                    "keys: {}: {}: '{keys}' cannot be bound: {why}",
                    context.name(),
                    action.name()
                )
            }
            KeymapError::Conflict {
                context,
                first,
                second,
            } if first.1 == second.1 => write!(
                f,
                "keys: {}: '{}' is bound to both {} and {}",
                context.name(),
                first.1,
                first.0.name(),
                second.0.name()
            ),
            KeymapError::Conflict {
                context,
                first,
                second,
            } => write!(
                f,
                "keys: {}: '{}' ({}) and '{}' ({}) cannot both be bound, since one begins the other",
                context.name(),
                first.1,
                first.0.name(),
                second.1,
                second.0.name()
            ),
        }
    }
}

impl std::error::Error for KeymapError {}

/// Keys bound to an action in a context
#[derive(Debug, Clone, PartialEq, Eq)]
struct Binding {
    /// Where the keys are pressed
    context: Context,
    /// The keys, in the order they are pressed
    keys: Vec<Chord>,
    /// What they do
    action: Action,
}

/// What a key press means where it was pressed
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resolved {
    /// Do this
    Action(Action),
    /// The keys pressed so far begin a binding, so wait for the next
    Pending,
    /// Type this character into the query box, the cell being edited, the row being filled in or the sidebar's filter
    Typed(char),
    /// Nothing is bound to it
    Unbound,
}

/// The keys of one context, as the list of every key has them
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bound {
    /// The context
    pub context: Context,
    /// Whether a key pressed now is asked of it
    pub active: bool,
    /// Each action bound there with its keys as written, and whether each does it now
    pub actions: Vec<(Action, Vec<(String, bool)>)>,
}

/// The keys bound to each action in each context
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Keymap {
    /// Every binding, no two of one context overlapping
    bindings: Vec<Binding>,
}

impl Default for Keymap {
    /// The default preset, with nothing of a user's laid over it
    fn default() -> Self {
        Self::new(&KeysConfig::default())
            .expect("a preset is refused by its own test before it is shipped")
    }
}

impl Keymap {
    /// Lay a user's keys over a preset
    ///
    /// # Arguments
    ///
    /// * `config` - The preset and the user's keys
    ///
    /// # Errors
    ///
    /// When the user's keys name something there is none of, or two of their bindings in one context
    /// conflict.
    pub fn new(config: &KeysConfig) -> Result<Self, KeymapError> {
        Self::layered(&[config])
    }

    /// Lay a user's keys over a preset, each layer over the ones before it
    ///
    /// A layer takes an action's keys, or a key, from those under it as a user's own take them from
    /// the preset, so only two bindings of one layer can conflict.
    ///
    /// # Arguments
    ///
    /// * `layers` - The keys to lay, the last one's preset the one that is started from
    ///
    /// # Errors
    ///
    /// When a layer names something there is none of, or two of its bindings in one context conflict.
    pub fn layered(layers: &[&KeysConfig]) -> Result<Self, KeymapError> {
        // start from the last preset a layer names
        let preset = layers
            .iter()
            .rev()
            .find_map(|layer| layer.preset)
            .unwrap_or_default();
        let preset = match preset {
            Preset::Vim => VIM,
            Preset::Plain => PLAIN,
        };
        let mut bindings = Vec::new();
        for (context, action, all) in SHARED.iter().chain(preset) {
            for keys in *all {
                Self::add(&mut bindings, Self::read(*context, *action, keys)?)?;
            }
        }
        // then lay each layer over what is there
        for layer in layers {
            Self::lay(&mut bindings, layer)?;
        }
        Ok(Self { bindings })
    }

    /// Lay one set of a user's keys over the bindings there are
    ///
    /// # Arguments
    ///
    /// * `bindings` - The bindings to lay them over
    /// * `config` - The user's keys, whose preset is not looked at
    fn lay(bindings: &mut Vec<Binding>, config: &KeysConfig) -> Result<(), KeymapError> {
        // read the user's bindings first, since they decide which of the others are kept
        let mut own: Vec<Binding> = Vec::new();
        let mut rebound: Vec<(Context, Action)> = Vec::new();
        for (context, actions) in &config.bindings {
            let context = Context::named(context)
                .ok_or_else(|| KeymapError::UnknownContext(context.clone()))?;
            for (name, all) in actions {
                let action = Action::named(name).ok_or_else(|| KeymapError::UnknownAction {
                    context,
                    name: name.clone(),
                })?;
                rebound.push((context, action));
                for keys in all {
                    Self::add(&mut own, Self::read(context, action, keys)?)?;
                }
            }
        }
        bindings.retain(|binding| {
            // an action the user gave keys to here keeps none it had, and a key the user bound here
            // is no longer another's
            !rebound.contains(&(binding.context, binding.action))
                && !own
                    .iter()
                    .any(|own| own.context == binding.context && overlap(&own.keys, &binding.keys))
        });
        bindings.append(&mut own);
        Ok(())
    }

    /// Read the keys of one binding, refusing any that could not be pressed there
    ///
    /// # Arguments
    ///
    /// * `context` - Where they are bound
    /// * `action` - What they are bound to
    /// * `written` - The keys as written, a space between them
    fn read(context: Context, action: Action, written: &str) -> Result<Binding, KeymapError> {
        let refuse = |why: String| KeymapError::BadKeys {
            context,
            action,
            keys: written.to_owned(),
            why,
        };
        let keys = written
            .split_whitespace()
            .map(Chord::parse)
            .collect::<Result<Vec<_>, _>>()
            .map_err(refuse)?;
        match keys.first() {
            None => Err(refuse("it names no key".to_owned())),
            // a character bound where text is typed could never be typed again
            Some(first) if context.types() && first.types().is_some() => {
                let into = match context {
                    Context::CellEdit => "cell",
                    Context::Form => "form",
                    Context::Download | Context::Export | Context::Upload => "path",
                    Context::Sidebar => "filter",
                    Context::Keys | Context::HistorySearch | Context::Palette => "search",
                    _ => "query",
                };
                Err(refuse(format!("'{first}' is typed into the {into} there")))
            }
            // a sequence is already waiting for its next key, and for no more than one
            Some(_) if context == Context::Sequence && keys.len() > 1 => {
                Err(refuse("only one key can be bound there".to_owned()))
            }
            Some(_) => Ok(Binding {
                context,
                keys,
                action,
            }),
        }
    }

    /// Add a binding to others, refusing one that overlaps them
    ///
    /// # Arguments
    ///
    /// * `bindings` - The bindings to add to
    /// * `binding` - The one to add
    fn add(bindings: &mut Vec<Binding>, binding: Binding) -> Result<(), KeymapError> {
        let overlapping = bindings
            .iter()
            .find(|other| other.context == binding.context && overlap(&other.keys, &binding.keys));
        match overlapping {
            // the same key given to the same action twice is no conflict, and is kept once
            Some(other) if other.action == binding.action && other.keys == binding.keys => Ok(()),
            Some(other) => Err(KeymapError::Conflict {
                context: binding.context,
                first: (other.action, written(&other.keys)),
                second: (binding.action, written(&binding.keys)),
            }),
            None => {
                bindings.push(binding);
                Ok(())
            }
        }
    }

    /// What keys mean in one context: an action, the start of a longer binding, or nothing
    ///
    /// # Arguments
    ///
    /// * `context` - The context
    /// * `keys` - The keys pressed, in order
    fn find(&self, context: Context, keys: &[Chord]) -> Option<Resolved> {
        // no two bindings of a context overlap, so the first that starts with these keys settles it
        self.bindings
            .iter()
            .find(|binding| binding.context == context && binding.keys.starts_with(keys))
            .map(|binding| match binding.keys.len() == keys.len() {
                true => Resolved::Action(binding.action),
                false => Resolved::Pending,
            })
    }

    /// Say what a key press means, keeping the keys pressed so far while a binding waits for more
    ///
    /// # Arguments
    ///
    /// * `contexts` - The active contexts, innermost first
    /// * `pending` - The keys pressed before this one that began a binding, emptied once it is settled
    /// * `key` - The key that was pressed
    pub fn resolve(
        &self,
        contexts: &[Context],
        pending: &mut Vec<Chord>,
        key: KeyEvent,
    ) -> Resolved {
        let chord = Chord::pressed(key);
        let waiting = !pending.is_empty();
        // a sequence can be given up on whatever it would have come to
        if waiting && let Some(resolved) = self.find(Context::Sequence, &[chord]) {
            pending.clear();
            return resolved;
        }
        pending.push(chord);
        // the innermost context these keys mean something in decides
        let resolved = contexts
            .iter()
            .find_map(|context| self.find(*context, pending));
        if resolved == Some(Resolved::Pending) {
            return Resolved::Pending;
        }
        // the keys are settled, whatever they came to
        pending.clear();
        match (resolved, chord.types()) {
            (Some(resolved), _) => resolved,
            // a character nothing took is typed, but never one that failed to finish a sequence
            (None, Some(c)) if !waiting && contexts.iter().any(|context| context.types()) => {
                Resolved::Typed(c)
            }
            (None, _) => Resolved::Unbound,
        }
    }

    /// The actions bound in a context, each with its keys as written, in the keymap's order
    ///
    /// # Arguments
    ///
    /// * `context` - The context
    pub fn bindings(&self, context: Context) -> Vec<(Action, Vec<String>)> {
        self.continuations(&[context], &[])
    }

    /// Every binding there is, a context at a time: the active ones first, then the rest
    ///
    /// # Arguments
    ///
    /// * `contexts` - The active contexts, innermost first
    #[must_use]
    pub fn everywhere(&self, contexts: &[Context]) -> Vec<Bound> {
        let rest = Context::ALL.iter().filter(|context| !contexts.contains(context));
        let every = contexts.iter().chain(rest).enumerate().map(|(place, context)| {
            let active = place < contexts.len();
            // the contexts inside this one, which take a key from it
            let inner = if active { &contexts[..place] } else { &[] };
            let mut actions: Vec<(Action, Vec<(String, bool)>)> = Vec::new();
            for binding in self.bindings.iter().filter(|binding| binding.context == *context) {
                let taken = self.bindings.iter().any(|other| inner.contains(&other.context) && overlap(&other.keys, &binding.keys));
                let key = (written(&binding.keys), active && !taken);
                // an action's keys are listed together
                match actions.iter_mut().find(|(action, _)| *action == binding.action) {
                    Some((_, keys)) => keys.push(key),
                    None => actions.push((binding.action, vec![key])),
                }
            }
            Bound { context: *context, active, actions }
        });
        every.filter(|bound| !bound.actions.is_empty()).collect()
    }

    /// The contexts an action is of: those either preset binds it in, then those the user does
    ///
    /// One the user has left without a key is still of the contexts it had one in.
    ///
    /// # Arguments
    ///
    /// * `action` - The action
    #[must_use]
    pub fn homes(&self, action: Action) -> Vec<Context> {
        let presets = SHARED.iter().chain(VIM).chain(PLAIN).map(|(context, bound, _)| (*context, *bound));
        let own = self.bindings.iter().map(|binding| (binding.context, binding.action));
        let mut homes = Vec::new();
        for (context, _) in presets.chain(own).filter(|(_, bound)| *bound == action) {
            if !homes.contains(&context) {
                homes.push(context);
            }
        }
        homes
    }

    /// The actions that could follow the keys pressed so far, each with the keys left to press
    ///
    /// # Arguments
    ///
    /// * `contexts` - The active contexts, innermost first
    /// * `pending` - The keys pressed so far
    pub fn continuations(
        &self,
        contexts: &[Context],
        pending: &[Chord],
    ) -> Vec<(Action, Vec<String>)> {
        let mut seen: Vec<&[Chord]> = Vec::new();
        let mut found: Vec<(Action, Vec<String>)> = Vec::new();
        for context in contexts {
            // what the contexts inside this one took, which hides this one's
            let inner = seen.len();
            for binding in self
                .bindings
                .iter()
                .filter(|binding| binding.context == *context)
            {
                let Some(rest) = binding
                    .keys
                    .strip_prefix(pending)
                    .filter(|rest| !rest.is_empty())
                else {
                    continue;
                };
                // a key an inner context settles, or waits on, never reaches this binding
                if seen[..inner].iter().any(|taken| overlap(taken, rest)) {
                    continue;
                }
                seen.push(rest);
                // an action's keys are listed together
                match found
                    .iter_mut()
                    .find(|(action, _)| *action == binding.action)
                {
                    Some((_, keys)) => keys.push(written(rest)),
                    None => found.push((binding.action, vec![written(rest)])),
                }
            }
        }
        found
    }
}

/// Takes the answers a terminal gave too late out of the keys the UI is sent
///
/// The UI's events have no word for these answers, so each arrives as alt and a character, the rest of it typed, then alt
/// and a backslash or control and `g`. One is known by its first two to four keys, so a key that may begin one is held until
/// the next says whether it does.
#[derive(Debug, Default)]
pub(crate) struct Late {
    /// The keys that may be the start of an answer
    held: Vec<KeyEvent>,
    /// How many keys of an answer were taken and when the last was, while one is arriving
    taking: Option<(usize, Instant)>,
}

impl Late {
    /// Take a key, handing back those that were pressed
    ///
    /// # Arguments
    ///
    /// * `key` - The key
    /// * `now` - When it arrived
    pub(crate) fn pass(&mut self, key: KeyEvent, now: Instant) -> Vec<KeyEvent> {
        if let Some((taken, last)) = self.taking.take()
            && taken < LATE_KEYS
            && now.duration_since(last) < LATE_GAP
        {
            // it goes on until its end
            let ends = (key.code == KeyCode::Char('\\') && key.modifiers.contains(KeyModifiers::ALT))
                || (key.code == KeyCode::Char('g') && key.modifiers.contains(KeyModifiers::CONTROL));
            if !ends {
                self.taking = Some((taken + 1, now));
            }
            return Vec::new();
        }
        self.held.push(key);
        match self.starts() {
            // all of a start: this is an answer
            Some(true) => {
                self.held.clear();
                self.taking = Some((0, now));
                Vec::new()
            }
            Some(false) => Vec::new(),
            // what was held was pressed, though this key may begin an answer of its own
            None => {
                let last = self.held.split_off(self.held.len() - 1);
                let mut pressed = std::mem::replace(&mut self.held, last);
                if self.starts().is_none() {
                    pressed.append(&mut self.held);
                }
                pressed
            }
        }
    }

    /// Whether the keys held are all of an answer's start, or some of it, if they are either
    fn starts(&self) -> Option<bool> {
        let alt = self.held.first()?.modifiers.contains(KeyModifiers::ALT);
        let typed: Option<String> = self.held.iter().map(|key| key.code.as_char()).collect();
        let typed = typed.filter(|_| alt)?;
        let start = LATE_STARTS.iter().find(|start| start.starts_with(&typed))?;
        Some(start.len() == typed.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The key presses a terminal's answer arrives as
    ///
    /// # Arguments
    ///
    /// * `answer` - The answer, `ESC` and a character being alt and that character, and `BEL` control and `g`
    fn keys(answer: &str) -> Vec<KeyEvent> {
        let mut keys = Vec::new();
        let mut held = KeyModifiers::NONE;
        for c in answer.chars() {
            match c {
                '\x1b' => held = KeyModifiers::ALT,
                '\x07' => keys.push(KeyEvent::new(KeyCode::Char('g'), KeyModifiers::CONTROL)),
                c => {
                    let shift = if c.is_uppercase() { KeyModifiers::SHIFT } else { KeyModifiers::NONE };
                    keys.push(KeyEvent::new(KeyCode::Char(c), held | shift));
                    held = KeyModifiers::NONE;
                }
            }
        }
        keys
    }

    /// What is left of some keys, all of which arrive at once
    ///
    /// # Arguments
    ///
    /// * `late` - What takes the answers out
    /// * `sent` - The keys
    fn passed(late: &mut Late, sent: &[KeyEvent]) -> Vec<KeyEvent> {
        let now = Instant::now();
        sent.iter().flat_map(|key| late.pass(*key, now)).collect()
    }

    /// Each answer is taken whole and nothing around it is, a key that only might have begun one among that
    #[test]
    fn a_late_answer_is_taken_out_of_the_keys() {
        let answers = ["\x1b_Gi=31;OK\x1b\\", "\x1bP>|kitty(0.45.0)\x1b\\", "\x1b]11;rgb:1e1e/1e1e/2e2e\x07"];
        for answer in answers.into_iter().chain([&*answers.concat()]) {
            let mut late = Late::default();
            assert_eq!(passed(&mut late, &keys(answer)), [], "{answer:?}");
            let typed = keys("j\x1b_x\x1b\\]11;P>|");
            assert_eq!(passed(&mut late, &typed), typed);
            // one in the middle of what is typed leaves the rest
            let around = [keys("q\x1bP"), keys(answer), keys("z")].concat();
            assert_eq!(passed(&mut late, &around), keys("q\x1bPz"), "{answer:?}");
        }
    }

    /// An answer that never ends takes no key pressed a while after it, nor more than so many
    #[test]
    fn an_answer_cut_short_gives_the_keys_back() {
        let (mut late, now) = (Late::default(), Instant::now());
        let j = KeyEvent::new(KeyCode::Char('j'), KeyModifiers::NONE);
        keys("\x1b_Gi=3").into_iter().for_each(|key| assert_eq!(late.pass(key, now), []));
        assert_eq!(late.pass(j, now + LATE_GAP), [j]);
        keys("\x1b_G").into_iter().for_each(|key| assert_eq!(late.pass(key, now), []));
        let left = passed(&mut late, &[j; LATE_KEYS + 5]);
        assert_eq!(left, [j; 5]);
    }
}
