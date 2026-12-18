use crossbeam::channel::RecvError;
use serialport;
use sqlx;
use std::io;
use thiserror::Error;
use tokio_cron_scheduler::JobSchedulerError;

#[derive(Error, Debug)]
pub enum Error {
    #[error("I/O")]
    Io(#[from] io::Error),
    #[error("Datebase")]
    Database(#[from] sqlx::Error),
    #[error("Serialport")]
    SerialPort(#[from] serialport::Error),
    #[error("JobScheduler")]
    JobScheduler(#[from] JobSchedulerError),
    #[error("RecvError")]
    RecvError(#[from] RecvError),
}
