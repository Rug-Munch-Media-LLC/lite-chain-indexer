"""lake — the 90-day B2 lake contract: layout, export, publish, backfill.

One public function per module (fleet canon). Import the module you need:

    from lite_indexer.lake.layout import partition_uri
    from lite_indexer.lake.backfill import BackfillSpec, BackfillPorts, backfill_dates

The package deliberately re-exports NOTHING: a function named `publish` at the
package root shadows the `publish` submodule and makes `from lite_indexer.lake
import publish` ambiguous (measured in this module's own first test run).
"""
