# Governed Delta DataFusion provider proof

The Python client resolves the qualified name and prepares a version through Arco's governed preview endpoints. It services the Rust child's ObjectStore requests over private pipes. Each list, head, or range operation uses the live Arco preparation. The verified manifest constrains object membership and range bounds. Arco checks authorization and the storage validator before disclosure. The client allows one renewal with the same input identity.

The Rust reader opens the explicit version with `DeltaTableBuilder::with_storage_backend`, then registers `DeltaTable::table_provider` in a DataFusion session. The loopback test checks for `DeltaScanExec` in the physical plan, tracks log reads, and verifies which data objects were read through Arco after physical execution began. The adapter keeps one requested span in memory and splits it into bounded Arco requests. It writes no snapshot files. Arrow JSON serializes the query result batches after execution.

The original Python delta-rs 1.2.1 pin exposes a DataFusion capsule built against Rust DataFusion 50.2. Its `DeltaTable` constructor takes a URI and storage options, with no ObjectStore injection parameter. The proof now uses the Rust delta-rs 0.32.4 and DataFusion 53.1.0 release pair with object_store 0.13.2. The standalone lockfile keeps this engine graph outside the Arco workspace. The original Python requirements file records the earlier wheel pins.

This fixture uses Arco's bounded JSON-log preview profile with in-memory storage. Arco's prepare call verifies the complete bounded snapshot. Provider reads and renewal continue through that same Arco HTTP contract.
