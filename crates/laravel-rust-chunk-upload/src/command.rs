//! The `uploads:clear` console command. PHP: `Pion\Laravel\ChunkUpload\Commands\ClearChunksCommand`.

use std::time::SystemTime;

use laravel::console::{Console, Verbosity, clap};
use laravel::container::Inject;

use crate::DiskChunkStorage;

/// Clears stale `.part` chunk files from the configured chunk upload directory.
///
/// PHP equivalent: `php artisan uploads:clear` (`ClearChunksCommand`).
#[derive(Debug, clap::Parser)]
#[command(
    name = "uploads:clear",
    about = "Clears the chunks upload directory. Deletes only .part objects."
)]
pub struct ClearChunksCommand;

impl ClearChunksCommand {
    /// Command signature registered in the Laravel console (`uploads:clear`).
    pub const SIGNATURE: &'static str = "uploads:clear";
}

#[laravel::console::command]
impl ClearChunksCommand {
    async fn handle(self, console: &mut Console, storage: Inject<DiskChunkStorage>) -> laravel::Result<()> {
        let report = storage
            .clear_old_chunks(SystemTime::now())
            .await
            .map_err(|err| laravel::abort_with(500, err.to_string()))?;

        if report.found == 0 {
            console.warn("Chunks: no old files");
            return Ok(());
        }

        if console.verbosity() >= Verbosity::Verbose {
            console.info(format!("Found {} chunk files", report.found));
            for path in &report.deleted_paths {
                console.line(format!("> {path}"));
            }
        }

        for (path, err) in &report.failed {
            console.error(format!("> chunk not deleted: {path} due an error: {err}"));
        }

        console.info(report.summary_message());

        if !report.failed.is_empty() {
            return Err(laravel::abort_with(
                500,
                format!("failed to clear {} stale chunk file(s)", report.failed.len()),
            ));
        }

        Ok(())
    }
}
