//! Agent adapters: pure argument transforms applied after template expansion and
//! before a run terminal starts. First registered adapter targets pi.

mod pi;

use std::path::{Path, PathBuf};

#[derive(Clone, Debug, PartialEq)]
pub enum Invocation<'a> {
    Argv(&'a [String]),
    Command(&'a str),
}

#[derive(Clone, Debug, PartialEq)]
pub enum AdaptedProgram {
    Argv(Vec<String>),
    Command(String),
}

pub struct AdapterInput<'a> {
    pub role_file: Option<&'a Path>,
    pub skills: &'a [PathBuf],
}

pub fn adapt(invocation: Invocation<'_>, input: &AdapterInput<'_>) -> AdaptedProgram {
    match invocation {
        Invocation::Argv(argv) => {
            AdaptedProgram::Argv(pi::adapt_argv(argv, input.role_file, input.skills).unwrap_or_else(|| argv.to_vec()))
        }
        Invocation::Command(command) => AdaptedProgram::Command(
            pi::adapt_command(command, input.role_file, input.skills).unwrap_or_else(|| command.to_string()),
        ),
    }
}

#[cfg(test)]
mod tests;
