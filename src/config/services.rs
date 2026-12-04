use laravel::config::Section;

#[derive(Debug, Clone, Section)]
pub struct Sentry {
    #[env("SENTRY_DSN")]
    pub dsn: Option<String>,
}

#[derive(Debug, Clone, Section)]
pub struct Azure {
    /// The blob service endpoint, including the account name, such as
    /// `http://127.0.0.1:9991/devstoreaccount1` for Azurite.
    #[env("AZURE_BLOB_ENDPOINT", required)]
    pub endpoint: String,

    /// The storage account the endpoint belongs to.
    #[env("AZURE_STORAGE_ACCOUNT", required)]
    pub account: String,

    /// The account's base64 encoded key.
    #[env("AZURE_STORAGE_KEY", required)]
    pub key: String,

    /// The container uploads stream into.
    #[env("AZURE_BLOB_CONTAINER", default = "uploads")]
    pub container: String,
}
