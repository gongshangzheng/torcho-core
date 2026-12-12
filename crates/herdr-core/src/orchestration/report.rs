//! Report capture at settle: the body, its bound, and its storage. This file
//! exists so leaf 3 has its home; the capture lands here, not in `run/`.

pub const REPORT_BODY_MAX_BYTES: usize = 256 * 1024;
