## Design

Use an explicit cluster publisher policy. Required node operations remain the default. For skip-all, require schema support, check the API dry run before writing and verify stored fields and allocation results. No automatic fallback. Do not mutate a live allocation to change modes. Stop submissions, drain, withdraw, and redeploy in the desired mode.

Use the same exclusive slot, durable epoch and revision-bound status protocol for both modes. Extract the common contract into dra-fabric where both paths share it. Retain ConfigMap storage and CDI integration in the example. Keep backend activation before binding independent of local preparation. Evaluate collective startup and topology separately. A plugin-free live run depends on qualified workers and an API server with DRAOptionalNodeOperations.
