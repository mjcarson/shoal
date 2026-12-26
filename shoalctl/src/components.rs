//! UI components for shoalctl
//!
//! This module contains reusable UI components that can be rendered
//! to the terminal frame.

mod help_overlay;
mod sidebar;
mod status_bar;
mod tab;

pub use help_overlay::HelpOverlay;
pub use sidebar::{Opened, Sidebar, SidebarKeys};
pub use status_bar::StatusBar;
pub use tab::{
    BUCKET_PAUSE, Bar, Browser, COLUMN_CAP, CellEditor, CellKind, Chosen, ClusterState, Column, Cost, CompletionMenu, CompletionState, DeleteKeys, DeletePreview, DeleteState, Deletes, Diagnosis, DownloadPrompt, Drill, ExportKeys, ExportPrompt, FRESH, Edit, EditOutcome, EditState,
    EditedRow, Edits, End, ErrorBar, Folded, FoldedSlot, Form, FormField, Found, Grid, Histogram, Hit, HistorySearch, Holds, KeyList, LATEST_PAGES, ListingState, Loaded, LogView, Menu, NodeRead, Note, Number, PAUSE, PREVIEW_BOUND, PageLine, PageRead, Paging, Palette, PaletteAction, PaletteKeys, Picked, PickedObject, Preview, PreviewKeys, Previewed, Progress, PromptKeys, QueryError, QueryLayout, QueryRow, Reach, Rest, RowsAs, SCAN_VIEW_ROWS, SaveKeys, SavePrompt, SavedKeys, SavedList, SessionKeys, SessionList, ScanRead, ScanView, NEW_QUERY, OCEAN, OTHERS, RenamePrompt, RunningKeys, RunningView, Target,
    SelectedRow, Selection, Shape, SortBy, Sourced, Statement, StatsView, Summary, Tab, TabContent, TabKind, TabName, TabQueryBar, TabSelector, TabState, ThemeKeys, ThemeList, TypedText, UploadKeys, UploadPreview, UploadPrompt, ValueEditor, WATCH_ROWS, Watch, Written,
    layout_query, mistake, pick, select_row,
};
pub(crate) use tab::{count, counted, cut, cut_start, drawn_chars, explained, found_none, grouped, pad, path_typed, read_value, refusal, spinner, time_taken, written_key};
