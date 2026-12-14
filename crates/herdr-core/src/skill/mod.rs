//! Embedded skill manuals and the boundary reference. Sources live beside this
//! file and are included at compile time; nothing is assembled at runtime.
pub const TERMINAL: &str = include_str!("terminal.md");
pub const SUPERVISION: &str = include_str!("supervision.md");
pub const BOUNDARIES: &str = include_str!("boundaries.org");
