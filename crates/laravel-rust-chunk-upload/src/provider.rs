//! The service provider. PHP: `Pion\Laravel\ChunkUpload\Providers\ChunkUploadServiceProvider`.

use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;
use laravel_rust_chunk_upload_core::HandlerFactory;

use crate::{ChunkUploadConfig, ClearChunksCommand, DiskChunkStorage};

/// Registers the `chunk_upload` configuration section, [`DiskChunkStorage`] singleton,
/// [`HandlerFactory`] singleton, `uploads:clear` console command, and scheduled cleanup task.
///
/// PHP equivalent: `Pion\Laravel\ChunkUpload\Providers\ChunkUploadServiceProvider`.
///
/// ```
/// use laravel::Application;
/// use laravel_rust_chunk_upload::ChunkUploadServiceProvider;
///
/// let _builder = Application::configure().with_providers(|providers| {
///     providers.add(ChunkUploadServiceProvider::new());
/// });
/// ```
#[derive(Debug, Clone, Copy, Default)]
#[non_exhaustive]
pub struct ChunkUploadServiceProvider;

impl ChunkUploadServiceProvider {
    /// Creates the service provider.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl ServiceProvider for ChunkUploadServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
    }

    fn register(&self, app: &mut Registrar) {
        app.commands().add::<ClearChunksCommand>();

        let cfg = app.config().section::<ChunkUploadConfig>().clone();
        if cfg.clear_schedule_enabled {
            let cron = cfg.clear_schedule_cron.clone();
            app.schedule().command("uploads:clear").cron(cron);
        }

        app.singleton(|app: Container| async move {
            let config = app.config().section::<ChunkUploadConfig>();
            config
                .build_handler_factory()
                .map_err(|err| laravel::abort_with(500, err.to_string()))
        });

        app.singleton(|app: Container| async move {
            let config = app.config().section::<ChunkUploadConfig>().clone();
            let core_cfg = config.to_core_config();
            let disk = laravel::storage::disk(&config.storage_disk)?;
            DiskChunkStorage::new(disk, core_cfg).map_err(|err| laravel::abort_with(500, err.to_string()))
        });
    }

    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        let config = app.config().section::<ChunkUploadConfig>();
        config
            .validate()
            .map_err(|err| laravel::abort_with(500, err.to_string()))?;
        app.resolve::<HandlerFactory>().await?;
        Ok(())
    }
}
