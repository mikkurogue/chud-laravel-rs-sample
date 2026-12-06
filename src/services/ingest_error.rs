use std::fmt;

use laravel::db::sqlx;

#[derive(Debug)]
pub enum IngestError {
    Config(String),
    Runtime(RuntimeError),
}

#[derive(Debug)]
pub enum RuntimeError {
    Source(String),
    Csv(String),
    Text(String),
    Database(sqlx::Error),
    Io(std::io::Error),
    Cancelled,
}

impl IngestError {
    pub fn config(message: impl Into<String>) -> Self {
        IngestError::Config(message.into())
    }

    pub fn source(message: impl Into<String>) -> Self {
        IngestError::Runtime(RuntimeError::Source(message.into()))
    }

    pub fn csv(message: impl Into<String>) -> Self {
        IngestError::Runtime(RuntimeError::Csv(message.into()))
    }

    pub fn text(message: impl Into<String>) -> Self {
        IngestError::Runtime(RuntimeError::Text(message.into()))
    }

    pub fn exit_code(&self) -> i32 {
        match self {
            IngestError::Config(_) => 2,
            IngestError::Runtime(_) => 1,
        }
    }
}

impl fmt::Display for IngestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IngestError::Config(message) => write!(f, "configuration error: {message}"),
            IngestError::Runtime(error) => match error {
                RuntimeError::Source(message) => write!(f, "source error: {message}"),
                RuntimeError::Csv(message) => write!(f, "csv error: {message}"),
                RuntimeError::Database(error) => write!(f, "database error: {error}"),
                RuntimeError::Io(error) => write!(f, "io error: {error}"),
                RuntimeError::Cancelled => write!(f, "import cancelled"),
                RuntimeError::Text(message) => write!(f, "text error: {message}"),
            },
        }
    }
}

impl std::error::Error for IngestError {}
impl From<sqlx::Error> for IngestError {
    fn from(error: sqlx::Error) -> Self {
        IngestError::Runtime(RuntimeError::Database(error))
    }
}
impl From<std::io::Error> for IngestError {
    fn from(error: std::io::Error) -> Self {
        IngestError::Runtime(RuntimeError::Io(error))
    }
}
