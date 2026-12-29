use serialport;
use sqlx;
use std::io;
use thiserror::Error;
use tokio::sync::oneshot::error::RecvError;
use tokio::time::error::Elapsed;

#[derive(Error, Debug)]
pub enum Error {
    #[error("I/O")]
    Io(#[from] io::Error),
    #[error("Datebase")]
    Database(#[from] sqlx::Error),
    #[error("Serialport")]
    SerialPort(#[from] serialport::Error),
    #[error("Elapsed")]
    Elapsed(#[from] Elapsed),
    #[error("RecvError")]
    RecvError(#[from] RecvError),
}
