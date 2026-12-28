# Tasks

## 1. Conditional revocation

- [x] 1.1 Replace unconditional activation with fenced device transitions and observable effective access. Test delayed removal, fresh reads after lost replies, epoch reuse, stale commands and independent slots.
- [x] 1.2 Exercise both modes in the standalone example, including controller-only transfer with no workers on 1.37. Document the confirmation contract and run the example on both schemas.

## 2. Node integration

- [x] 2.1 Test an offline worker with surviving metadata, a different replacement UID and delayed cleanup. Verify exact endpoint access before, during and after revocation.
- [x] 2.2 Test same-UID reacquisition, attach interrupted by revocation and stale local handles. Verify replacement access survives ambiguous cleanup until trusted drain. Document the separation of device revocation and cleanup.

## 3. Integration checks

- [x] 3.1 Run both schema matrices, isolated consumers, strict Clippy, formatting and strict OpenSpec validation. Record results and simulation limits.
