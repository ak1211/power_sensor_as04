use chrono::{DateTime, Local};
use std::result;

pub mod error;
pub mod serialport_channel;
pub mod table;

pub use error::Error;

pub type Result<T, E = Error> = result::Result<T, E>;

pub type DataPoint<T> = (DateTime<Local>, T);
