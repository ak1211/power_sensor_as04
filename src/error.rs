use serialport;
use sqlx;
use std::io;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum Error {
    #[error("I/O")]
    Io(#[from] io::Error),
    #[error("Datebase")]
    Database(#[from] sqlx::Error),
    #[error("Serialport")]
    SerialPort(#[from] serialport::Error),
}
