---
id: "m26steps"
title: "M26's steps and its exit"
group: "scans-plan"
needs: ["M25", "listing-fields-apart"]
docs: ["../whats-left-todo.md#finishing-m26", "../milestones.md#m26-listing-a-buckets-objects", "../bucket-listing.md"]
nodes:
  - id: "m26-plan"
    title: "The plan's decisions, drawn"
    status: done
    docs: ["../bucket-listing.md#as-planned-at-m26s-start-2026-11-18"]
    description:
      why: "W9 named a listing's target, fingerprint and answer only in outline, and left open how its frames are gated on a cluster and what shoalctl's bucket view is."
      what: "A listing is a scan page of kind 2 naming the bucket's id, answered in entries, fingerprinted with its layout and gated by wire 21; shoalctl lists by SHQL's `LIST`."
  - id: "m26-frames"
    title: "A listing's frames: entries, its fingerprint, wire 21"
    status: done
    needs: ["m26-plan"]
    docs: ["../../../features/bucket-listing-on-the-shard.md#on-the-wire"]
    description:
      why: "No frame carried a listing's answer: a page of kind 2 was refused by every build, and no type held an entry's fields apart from the engine's row."
      what: "`ListedObject` is a listing's entry in `shoal-proto`, its archived bytes pinned by `LISTING_LAYOUT`; an answer carries them in chunks of kind 4, and wire 21 gates them on a cluster."
    acceptance:
      - unit: { text: "A listing's entries archive as their pinned bytes, and the listing's fingerprint mixes in its layout", test: "shoal-proto/src/shared/listing.rs::a_listed_objects_bytes_are_pinned", status: met }
      - unit: { text: "A listing's page with a spec, partitions or terms is refused by name, and one without is asked of a node", test: "shoal-proto/src/shared/protocol/scan/frame_tests.rs::a_listings_page_takes_no_spec_partitions_or_terms", status: met }
      - unit: { text: "A listing's answer whose chunks are not entries, or whose entries do not validate, hands out no entry", test: "shoal-proto/src/shared/protocol/scan/listing.rs::a_listing_chunk_that_does_not_validate_hands_out_no_entry", status: met }
  - id: "F158"
    title: "F158 A bucket's listing on the shard"
    status: done
    needs: ["m26-frames"]
    docs: ["../../../features/bucket-listing-on-the-shard.md"]
    description:
      why: "A node had no page that reads a bucket's `ObjectMeta` rows for a client: every scan of a generated table is refused, and the fields walk's rows were decoded whole, inline bytes and all."
      what: "A node answers a listing's page under the bucket's `scan` grant, reading its rows' fields records, resident rows captured as their fields, and handing out each live entry's fields, never an object's bytes."
    acceptance:
      - integration: { text: "A page of kind 2 naming a bucket is answered in entries of its live objects alone, counted as a listing", test: "shoal/tests/listings.rs::a_listing_page_is_answered_in_entries_of_live_objects", status: met }
      - integration: { text: "A principal with `read` on the bucket and not `scan` is refused by name", test: "shoal/tests/listings.rs::a_listing_needs_the_buckets_scan_grant", status: met }
      - integration: { text: "A query or a scan naming `ObjectMeta` is still refused `GeneratedTable`", test: "shoal/tests/listings.rs::a_generated_table_is_still_refused_by_name", status: met }
      - integration: { text: "Entries of inline objects carry no bytes, resident or archived", test: "shoal/tests/listings.rs::a_listing_never_carries_an_objects_bytes", status: met }
      - performance: { text: "A resident listing of 16 KiB inline objects runs faster with its rows captured as their fields than whole", metric: "listing-16k-resident", at-least: 400000 }
    performance:
      labels: ["Whole", "Fields"]
      note: "In process on europa (Ryzen 9 7945HX, powersave, taskset -c 12-15), the Optane's XFS, 20,000 resident inline objects, four listings a side alternating; medians and ranges (`what_a_listing_costs_an_entry`)."
      metrics:
        - name: "16 KiB resident, entries a second"
          key: "listing-16k-resident"
          better: higher
          before: [326034, 300824, 355249]
          after: [448127, 407720, 449665]
        - name: "16 KiB resident, bytes copied on the loop an entry"
          better: lower
          before: 16744
          after: 320
        - name: "1 KiB resident, entries a second"
          better: higher
          before: [469686, 434729, 556451]
          after: [561264, 386534, 564426]
  - id: "F159"
    title: "F159 A client's listing"
    status: done
    needs: ["F158"]
    docs: ["../../../features/client-listing.md"]
    description:
      why: "A client had no call that lists a bucket: its handle reached one object by its exact path, and the scan driver knew tables alone."
      what: "`client.bucket::<M>().list()` lists every live object of a bucket once, at `Quorum` unless asked otherwise, resumable from its token, through the scan driver on a node or a cluster."
    acceptance:
      - integration: { text: "Every live object of a bucket, each once, across every tablet, resident and archived", test: "shoal/tests/listings.rs::a_listing_lists_every_live_object_once", status: met }
      - integration: { text: "Two paths of one row, both listed", test: "shoal/tests/listings.rs::colliding_paths_are_each_listed", status: met }
      - integration: { text: "A listing resumed from its checkpoint lists every object once", test: "shoal/tests/listings.rs::a_listing_resumes_from_its_checkpoint", status: met }
      - unit: { text: "A client with no engine lists a bucket", test: "shoal-client-check/tests/client_half.rs::a_client_lists_a_bucket", status: met }
  - id: "m26-cluster"
    title: "A listing across a cluster, held to its promises"
    status: done
    needs: ["F159"]
    docs: ["../../../features/client-listing.md#tests"]
    description:
      why: "Nothing showed a listing of a real cluster keeps S3's promises for writes acknowledged before it began, or lists each object once through a kill under its pages."
      what: "Fixture rows list a replicated bucket after acknowledged puts and deletes beside a writer, below and past wire 21, and through a copy killed under a page, each object listed once."
    acceptance:
      - integration: { text: "At `Quorum` every put acknowledged before the listing began is listed and no object whose delete was", test: "shoal/tests/cluster_fixture.rs::a_quorum_listing_sees_every_acknowledged_put_and_no_acknowledged_delete", status: met }
      - integration: { text: "A cluster refuses a listing by name until wire 21 is activated", test: "shoal/tests/cluster_fixture.rs::a_cluster_answers_no_listing_before_its_activation", status: met }
      - integration: { text: "A listing through a copy killed under its page lists every object once", test: "shoal/tests/cluster_fixture.rs::a_listing_survives_a_copy_killed_under_a_page", status: met }
  - id: "F160"
    title: "F160 LIST in SHQL and shoalctl's bucket view"
    status: done
    needs: ["F159"]
    docs: ["../../../features/shql-list.md"]
    description:
      why: "shoalctl's query tab could scan a table but not list a bucket, and SHQL had no statement that names a bucket."
      what: "`LIST <Bucket> [LIMIT n]` lists a bucket by name, in shoalctl a page at a time as `SCAN` is, each object's path, size, ETag, modified time and content type."
    acceptance:
      - unit: { text: "`LIST` names its bucket and an optional limit, and anything after them is refused where it starts", test: "shoal-proto/src/shared/queries/parser/tests.rs::a_list_names_its_bucket_and_limit", status: met }
      - integration: { text: "A bucket listed by SHQL hands out each live object's fields as text, held to its limit", test: "shoal/tests/listings.rs::shql_list_lists_a_bucket_as_text", status: met }
  - id: "F161"
    title: "F161 The bench's list kind and a listing beside a load"
    status: done
    needs: ["F159"]
    docs: ["../../../features/bench-listings.md"]
    description:
      why: "`shoaladm bench` could scan a table whole and beside a load, but had no arm or event that lists a bucket, which M26's exit measures."
      what: "`--list-buckets` makes arms of whole listings, `list/{Bucket}/none`, each page recorded under its member, and the `scan` event lists a bucket `--event-table` names."
    acceptance:
      - integration: { text: "A bucket arm lists, counting entries", test: "examples/bench_dataset/tests/scans.rs::a_list_kind_drives_a_buckets_listing", status: met }
      - integration: { text: "A run naming buckets to list puts their objects and runs list arms alone", test: "examples/bench_dataset/tests/objects.rs::a_listing_run_writes_a_capture", status: met }
      - unit: { text: "A spec naming no bucket to list keeps its digest", test: "shoal-loadgen/src/spec.rs::a_spec_naming_no_listing_keeps_its_digest", status: met }
  - id: "m26-close"
    title: "The workspace run, a review, the cell before and after"
    status: done
    needs: ["m26-cluster", "F160", "F161"]
    docs: ["../whats-left-todo.md#finishing-m26"]
    description:
      why: "M26's whole change was not yet run as one workspace, read by fresh reviewers for its correctness and its security, or measured on the reference cell."
      what: "The workspace passes whole, every finding of the reviews is fixed or filed, and on titan the reference cell is within its ranges against the commit before M26."
  - id: "m26-exit"
    title: "The exit's rounds on the lab"
    status: done
    needs: ["m26-close"]
    docs: ["../m26-exit.md", "../milestones.md#m26-listing-a-buckets-objects"]
    performance:
      labels: ["Inline", "Striped"]
      note: "Four rounds on the side cluster `m26` (europa and the Zen1 hosts titan and hyperion), 262,144 objects a bucket, 16 KiB held inline and 64 KiB as stripes, each listed alone for 120 s after a restart; medians and ranges ([the record](../m26-exit.md)). Run 2026-11-18; predictions 6 and 7 missed, and M26 was delivered with them recorded, as decided with the user."
      metrics:
        - name: "Listed alone, entries a second"
          better: higher
          before: [26463, 25964, 27201]
          after: [95020, 93952, 98119]
        - name: "Device bytes an entry, the Zen1 hosts"
          before: [1268, 1250, 1280]
          after: [462, 456, 483]
        - name: "Archived entries a device read, titan"
          better: higher
          before: 3.02
          after: 21.7
    description:
      why: "Nobody knew whether the cell keeps W7's budget beside a listing of a cluster's bucket, or how many entries a second a member lists of inline and of striped objects."
      what: "Once run, M23's harness has listed a bucket of inline objects and one of striped objects beside the cell and alone, every object once, and M26 is delivered on its record."
---
# M26's steps and its exit

M26's steps in the order they are built and its exit on the lab, drawn on [Finishing M26](../whats-left-todo.md#finishing-m26).
