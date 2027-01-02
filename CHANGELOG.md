# Changelog

## Unreleased

### Added

- **Nothing paid for gets lost when a call fails halfway.** `CreateTask` and `RetryTask` failures
  carry a `*CreateError` with the `IdempotencyKey` that was sent, `OutcomeUnknown` (whether a task
  may exist after all) and the `TaskID` when a damaged response still named it. `WaitForTerminal`
  failures carry a `*WaitError` with the `TaskID`, including a cancelled context, a passed deadline,
  a refused poll, a network fault and `*WaitTimeoutError`. Find them with `errors.As`; the error text
  says how to get the task back. A `409` with `Retry-After` counts as unknown: an earlier request
  with the same key is still being processed, so wait and resend under that key. So does a refusal
  that follows a lost answer, including when `net/http` itself repeated the request because a reused
  connection broke.
- Sentinels for `errors.Is`: `ErrInsufficientBalance`, `ErrSpendCapReached` and `ErrPermission`, with
  `ErrModelNotAllowed`, `ErrIPNotAllowed`, `ErrRegionBlocked`, `ErrAdultConfirmationRequired` and
  `ErrEmailNotVerified` under it, and the codes `CodeModelNotAllowed`, `CodeIPNotAllowed`,
  `CodeRegionBlocked` and `CodeAdultConfirmationRequired`.

### Changed

- A call the server refused is still returned as `*APIError`, and `errors.Is` still matches
  `context.Canceled` and `context.DeadlineExceeded`. Two comparisons that used to work by accident no
  longer do: `err == context.Canceled` on an error from `CreateTask`, `RetryTask` or
  `WaitForTerminal` (use `errors.Is`), and an `APIError` literal without field names.
- An accepted submission whose response names no task is now an error instead of a result with an
  empty `TaskID`. The ID is read from the `Location` header first.
- The pinned contract follows the published one: new failure reasons for top-ups and checkout, and
  the fields that come with them.

## v0.4.0 — 2026-11-03

### Added

- `TaskOutput.Embeddings` (`TaskEmbeddings`, `TaskEmbedding`): the vectors an embedding model
  returns, with the measured `InputTokens`. Until now they were decoded into nothing, so a
  succeeded embedding task looked empty.
- `TaskTranscript.Segments`: timed phrases, with speaker labels when the model reports them,
  separate from the word-level timestamps in `Words`.

### Changed

- The pinned contract follows the published one: OpenAI-compatible speech, embeddings and realtime
  routes, `mesh`, `subtitle` and `segment` asset roles, SVG images and model `outputSpecs`.

## v0.3.0 — 2026-10-23

### Added

- **The asset library.** Saved files are kept until they are deleted and are referenced as
  `spicy://a/<id>` in any media field of model inputs sent with keys of the same workspace; an
  upload's `spicy://` URI lasts one day. The key decides the library: a personal key reaches the
  personal library, a team key that team's shared library, where the creator's current role decides
  what may change.
  - `SaveAsset(ctx, SaveAssetInput, idempotencyKey)` saves a task output (`TaskID` with `Key` or
    `Index`), a committed upload (`FileID`) or a public URL (`URL`). It sends the required
    `Idempotency-Key` itself when the argument is empty, the same one on every retry of the call;
    pass your own to replay a save.
  - `ListAssets` and `EachAsset` take `ListAssetsOptions`: `Kind`, `Source` (one or several), `Q`,
    `Favorite` (a `*bool`, so `false` lists the assets that are not favorites), `CollectionID`,
    `EntityID`, `Sort` (`AssetSortRecent`, `AssetSortOldest`, `AssetSortName`, `AssetSortSize`),
    `Cursor` and `Limit`. `EachAsset` follows `NextCursor` and repeats the filters and sort on every
    page; a cursor that comes back twice is refused instead of looping.
  - `GetAsset`, `UpdateAsset` (`Name`, `Favorite` or both; only what you set is sent),
    `DeleteAsset` and `GetAssetUsage`, which carries `Scope`.
  - `UploadAssetFile(ctx, path, UploadAssetOptions)` uploads a local file and saves it in one call;
    the name defaults to the file name, cut to 80 characters.
  - `ListCharacters`, `EachCharacter` and `GetCharacter` read the library's characters (named,
    ordered sets of images) with their images in order; `AssetCharacter.URIs` lists their
    references. Characters are read-only through the API.
  - Asset IDs are accepted as `ast_…` or as the `spicy://a/…` reference. Empty IDs, blank filters,
    an unknown `Sort` and a save that mixes two sources fail before anything is sent.
  - New types: `LibraryAsset` (a saved file; `Asset` remains one output of a task), `AssetList`,
    `AssetCharacter`, `AssetCharacterList`, `DeletedAsset`, `AssetUsage`, `AssetPlan`,
    `AssetScope`, `AssetLimits` and `AssetUsageTotals`.
- **`APIError.Reason`**, read from a failure envelope's `data.reason`. The asset library uses
  `asset_library_locked`, `asset_library_full`, `asset_file_too_large`, `asset_daily_limit`,
  `asset_storage_full`, `asset_permission_denied`, `asset_workspace_forbidden` and
  `asset_entity_name_taken`, exported as the `ReasonAsset*` constants with `AssetErrorReasons` and
  `IsAssetErrorReason`; any other value is passed through unchanged. `APIError.Error` names the
  reason when there is one.
- **LoRA weight uploads.** `UploadFile` maps `.safetensors` to `application/octet-stream`, the
  upload type for `loras[].path`, with its own 2 GiB ceiling.

### Changed

- `UploadFile` streams the file from disk with a declared length instead of reading it into memory
  first, so a 2 GiB LoRA file does not need 2 GiB of memory. It also refuses an empty file and
  anything that is not a regular file before asking for a ticket.
- A retryable failure whose `Retry-After` is longer than this client waits between attempts (8
  seconds), or than the context has left, is now returned at once with its `RetryAfter` and
  `Reason`. It used to be retried early against a limit that had not moved, or end in the
  context's own deadline error, which hid what the server said; the asset library's daily limit
  (429 until 00:00 UTC) is the case that made this visible. Shorter waits are retried as before.
- The pinned `contracts/openapi.yaml` matches the contract published on 2026-10-23, including the
  asset routes and `POST /api/v1/files/import` (which this package does not wrap).
  `TestContractHasNotDrifted` also pins the asset reasons, sorts and sources.

## v0.2.0 — 2026-10-05

### Module path

The module moved to the `spicyapi-ai` GitHub organization. To upgrade from v0.1.x, change
your imports to `github.com/spicyapi-ai/spicy-go` and run:

```bash
go get github.com/spicyapi-ai/spicy-go@v0.2.0
go mod tidy
```

The package name remains `spicy`.

### Added

- Reference documents can be uploaded: PDF, Word, Excel, PowerPoint, Keynote, Pages, Numbers,
  plain text and Markdown. Before this release the client refused them locally. `UploadFile`
  infers the type from the extension for all of them except Keynote, because `.key` is also the
  usual name of a PEM private key; pass `application/vnd.apple.keynote` explicitly.
- `TaskOutput.Transcript` (`TaskTranscript`, `TaskTranscriptWord`, `TaskTranscriptChannel`): the
  structured speech-to-text result, with word timings, speaker labels, the detected language and
  per-channel transcripts.
- `Asset.Layer` (`AssetLayer`): stacking order, name and bounding box for the outputs of a
  layer-decomposition task.
- `TaskListItem.RequestID`: the `X-Request-Id` of the request that created a task, which ties a
  synchronous text call made through the compatible endpoints to its charge.
- `Model.Toolkit`: the catalogue grouping, now `subject-swap` or `studio-tools`.
- `CodeEmailNotVerified` (40310): the account's email address is not verified yet, so its keys
  cannot run models.

### Changed

- The pinned contract in `contracts/openapi.yaml` is refreshed to the one published on 2026-10-05.
- Documentation now covers audio models, the `per_1k_characters` price unit, persona images as
  `spicy://p/<assetId>` in image fields, the `edit` task filter (which also selects the `image-edit`
  tools), the one case where a failed task is charged (a `content_rejected` refusal on a model whose
  page says refusals are billed), and using uploaded `spicy://f/` URIs in chat message parts.

## v0.1.2 — 2026-09-20

Identical to v0.1.1 apart from the `retract v0.1.0` directive in `go.mod`.

## v0.1.1 — 2026-09-20

v0.1.0 with every source comment in English.

## v0.1.0 — 2026-09-20 (retracted)

Initial release: the asynchronous generation flow, the three-step upload and webhook verification.
