# Media contract review

Reference: MediaManager.ts, MediaLibrary/File/Item, types, image contracts and
MediaManager/ImageVariantRenderer/ImageVariantRequest/SharpImageProcessor tests.

Library identity is (scopeType,scopeId,key), created race-safely. A managed file
is an immutable ULID+disk/key+metadata, initially private and separate from browser
placements. Folder tree and duplicate visible names are library-scoped; attaching
a file from another library fails. Failed metadata persistence cleans sourcebytes;
delete removes owned variants, placements and source. Applications authorize an
opaque scope before resolving files; URLs never imply authorization.

Image variants accept only widths1..4096, never enlarge, use versionedcachekeys,
coalesce equal requests, and bound active processing2/time20s/pixels40M. Uploaded
image reconstruction fully decodes before trusted storage. SVG/GIF variant pass-
through preserves responsive/vector and animation semantics. Real processor is
behind a trait. Tests belong to media/tests, with real storage and disposableDB.

## Word document pictures

Reviewed TypeScript MediaManager.documentImages, wordImages.ts and DocumentImages.test.ts.
Keep the first body use of each path with its alternative text and adjoining quotes.
Pictures live on the owner's disk and library as private media. One durable receipt
owns child identities across concurrent first reads and deletion retries. Source bytes,
XML tokens, picture size and count are bounded. External targets are never fetched.
