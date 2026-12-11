//! Network I/O of a connection: connecting, and the task reading and writing an
//! established connection.

pub(crate) mod connection;
pub(crate) mod reader;
pub(crate) mod tcp;
#[cfg(test)]
pub(crate) mod testutil;
pub(crate) mod transport;
pub(crate) mod writer;
