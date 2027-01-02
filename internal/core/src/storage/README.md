# Storage-v2 field-data reads

Selected row groups are read in contiguous byte windows; each window's parallel
readers are drained and joined before the next starts. The default budget is
`DEFAULT_FIELD_MAX_MEMORY_LIMIT`, charged by the column-group file's stored Arrow
byte estimate for all columns. Oversized or unknown-size row groups run alone;
reader/decoder buffers and data retained by the visitor add to this estimate.

The shared reader consumes each column group's files in the supplied order,
which is the order recorded in the segment metadata. File names carry no
order: log IDs can go down between files. This boundary covers BuildSession's
primary and optional fields, cache reads, and the text/JSON stats build paths.
Manifest reads use separate visitors and retain the file order described by
their manifest.
