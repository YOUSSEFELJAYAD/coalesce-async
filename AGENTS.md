# coalesce-async

- Work in `src/` and add regressions under `tests/`. Keep the public exports in `src/index.ts` consistent with the API docs. Generate tracked `dist/` files with `npm run build`.
- Use Node 24 and `npm ci` for a clean checkout. Run `npm run build` and `npm test`. Redis tests need a disposable local Redis on `REDIS_TEST_PORT` or the cached Docker image `redis:7-alpine`. Report any skips.
- When changing keys or middleware, check that requests with different authorization or tenant context stay isolated. For cancellation and retries, verify the surviving callers and count actual upstream calls. For distributed changes, run the real Redis suite.
- Keep installed dependencies out of Git. The optional local hook in `.githooks/pre-commit` needs Gitleaks. Check for existing hooks before installing it.
