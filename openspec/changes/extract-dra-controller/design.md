## Design

Move the existing slice publisher, status clients, API extensions and their tests to dra-controller. Keep the existing runtime as a downstream consumer with explicit re-exports. Keep registration, sockets, claim resolution and CDI in dra. Share the readiness signal across the crate boundary and expose a cancellable publisher loop. Reconciliation must still reject ownership conflicts and dropped fields, preserve generations and distinguish an empty pool from withdrawal.

Keep schema choice with consumers. Verify the production dependency graph independently of workspace dev dependencies. No cluster object migration is required. Reverting the extraction restores the original implementation and wire format.
