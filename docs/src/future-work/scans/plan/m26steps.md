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
    needs: ["m26-plan"]
    docs: ["../bucket-listing.md#on-the-wire"]
    description:
      why: "No frame carried a listing's answer: a page of kind 2 was refused by every build, and no type held an entry's fields apart from the engine's row."
      what: "`ListedObject` is a listing's entry in `shoal-proto`, its archived bytes pinned by `LISTING_LAYOUT`; an answer carries them in chunks of kind 4, and wire 21 gates them on a cluster."
    acceptance:
      - unit: { text: "A listing's entries archive as their pinned bytes, and the listing's fingerprint mixes in its layout" }
      - unit: { text: "A listing's page with a spec, partitions or terms is refused by name, and one without is asked of a node" }
      - unit: { text: "A listing's answer whose chunks are not entries, or whose entries do not validate, hands out no entry" }
  - id: "F158"
    title: "F158 A bucket's listing on the shard"
    needs: ["m26-frames"]
    docs: ["../bucket-listing.md#a-listing-is-a-scan-with-a-target"]
    description:
      why: "A node had no page that reads a bucket's `ObjectMeta` rows for a client: every scan of a generated table is refused, and the fields walk's rows were decoded whole, inline bytes and all."
      what: "A node answers a listing's page under the bucket's `scan` grant, reading its rows' fields records and handing out each live entry's fields where they lie, never an object's bytes."
    acceptance:
      - integration: { text: "A page of kind 2 naming a bucket is answered in entries of its live objects alone" }
      - integration: { text: "A principal with `read` on the bucket and not `scan` is refused by name (a_listing_needs_the_buckets_scan_grant)" }
      - integration: { text: "A query or a scan naming `ObjectMeta` is still refused `GeneratedTable` (a_generated_table_is_still_refused_by_name)" }
      - integration: { text: "Entries of inline objects carry no bytes, resident or archived (a_listing_never_carries_an_objects_bytes)" }
      - performance: { text: "Entries a second and device bytes an entry, resident and archived, measured in process (what_a_listing_costs_an_entry)" }
  - id: "F159"
    title: "F159 A client's listing"
    needs: ["F158"]
    docs: ["../bucket-listing.md#what-a-listing-promises"]
    description:
      why: "A client had no call that lists a bucket: its handle reached one object by its exact path, and the scan driver knew tables alone."
      what: "`client.bucket::<M>().list()` lists every live object of a bucket once, at `Quorum` unless asked otherwise, resumable from its token, through the scan driver on a node or a cluster."
    acceptance:
      - integration: { text: "Every live object of a bucket, each once, across every tablet (a_listing_lists_every_live_object_once)" }
      - integration: { text: "Two paths of one row, both listed (colliding_paths_are_each_listed)" }
      - integration: { text: "A listing resumed from its checkpoint lists every object once" }
      - unit: { text: "A client with no engine lists a bucket" }
  - id: "m26-cluster"
    title: "A listing across a cluster, held to its promises"
    needs: ["F159"]
    docs: ["../bucket-listing.md#what-a-listing-promises"]
    description:
      why: "Nothing showed a listing of a real cluster keeps S3's promises for writes acknowledged before it began, or lists each object once through a kill under its pages."
      what: "Fixture rows list a replicated bucket after acknowledged puts and deletes, below and past wire 21, and through a copy killed under a page, each object listed once."
    acceptance:
      - integration: { text: "At `Quorum` every put acknowledged before the listing began is listed and no object whose delete was (a_quorum_listing_sees_every_acknowledged_put_and_no_acknowledged_delete)" }
      - integration: { text: "A cluster refuses a listing by name until wire 21 is activated" }
      - integration: { text: "A listing through a copy killed under its page lists every object once" }
  - id: "F160"
    title: "F160 LIST in SHQL and shoalctl's bucket view"
    needs: ["F159"]
    docs: ["../api.md#shql-and-shoalctl"]
    description:
      why: "shoalctl's query tab could scan a table but not list a bucket, and SHQL had no statement that names a bucket."
      what: "`LIST <Bucket> [LIMIT n]` lists a bucket by name, in shoalctl a page at a time as `SCAN` is, each object's path, size, ETag, modified time and content type."
    acceptance:
      - unit: { text: "`LIST` names its bucket and an optional limit, and anything after them is refused where it starts" }
      - integration: { text: "A bucket listed by SHQL hands out each live object's fields as text" }
  - id: "F161"
    title: "F161 The bench's list kind and a listing beside a load"
    needs: ["F159"]
    docs: ["../performance.md#what-the-driver-gains"]
    description:
      why: "`shoaladm bench` could scan a table whole and beside a load, but had no arm or event that lists a bucket, which M26's exit measures."
      what: "`--list-buckets` makes arms of whole listings, `list/{Bucket}/none`, each page recorded under its member, and the `scan` event lists a bucket `--event-table` names."
    acceptance:
      - integration: { text: "A bucket arm lists, counting entries (a_list_kind_drives_a_buckets_listing)" }
      - unit: { text: "A spec naming no bucket to list keeps its digest" }
  - id: "m26-close"
    title: "The workspace run, a review, the cell before and after"
    needs: ["m26-cluster", "F160", "F161"]
    docs: ["../whats-left-todo.md#finishing-m26"]
    description:
      why: "M26's whole change was not yet run as one workspace, read by fresh reviewers for its correctness and its security, or measured on the reference cell."
      what: "The workspace passes whole, every finding of the reviews is fixed or filed, and on titan the reference cell is within its ranges against the commit before M26."
  - id: "m26-exit"
    title: "The exit's rounds on the lab"
    needs: ["m26-close"]
    docs: ["../milestones.md#m26-listing-a-buckets-objects"]
    description:
      why: "Nobody knew whether the cell keeps W7's budget beside a listing of a cluster's bucket, or how many entries a second a member lists of inline and of striped objects."
      what: "Once run, M23's harness has listed a bucket of inline objects and one of striped objects beside the cell and alone, every object once, and M26 is delivered on its record."
---
# M26's steps and its exit

M26's steps in the order they are built and its exit on the lab, drawn on [Finishing M26](../whats-left-todo.md#finishing-m26).
