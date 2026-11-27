---
id: "listing-fields-apart"
title: "A listing's fields kept apart from inline bytes"
group: "scans-plan"
needs: ["X19"]
docs: ["../../../features/listing-fields-apart.md", "../milestones.md#beside-the-gates", "../contract.md#x19-measured-the-edges-decided-with-the-user-2026-11-07"]
nodes:
  - id: "f155-chains"
    title: "A chain names a fields record, on disk and in the map"
    status: done
    docs: ["../../../features/listing-fields-apart.md#what-it-does"]
    description:
      why: "An archive's map named a partition's base and the records over it, with nowhere to name a second, smaller copy of a row beside them."
      what: "A chain's `fields` names a fields record beside a base of one record, logged as a boxed `MapIntent::Fields` and marked by an index slot's top bit, which no older page sets."
      details: "`records`, `is_single` and `bytes` keep their fold meaning and never name it; `held_records` and `held_bytes`, which the replay, the counters, the gather and the sweep take, do."
  - id: "f155-hook"
    title: "A row that keeps bytes apart, and wire 19"
    status: done
    needs: ["f155-chains"]
    docs: ["../../../features/listing-fields-apart.md#what-it-does"]
    description:
      why: "No row could say which of its bytes a listing leaves out, and a build before F155 cannot read a fields record's intent, so writing one needed a version to gate it."
      what: "A row names the field whose bytes it keeps apart (`fields_apart`), a bucket's `ObjectMeta` its entries, each inline object still marked inline without its bytes; wire 19 gates it."
  - id: "f155-gate"
    title: "The gate, decided before a shard makes its tables"
    status: done
    needs: ["f155-hook"]
    docs: ["../../../features/listing-fields-apart.md#what-it-does"]
    description:
      why: "A build before F155 ends its intent log at a fields record's frame, so no node may write one before wire 19 is activated, a merge at its start included."
      what: "Each shard settles its `FieldsGate` before making its tables, so a start's merge is gated like every later one: a cluster node writes fields records only once wire 19 is activated."
  - id: "f155-writes"
    title: "Merges, passes and installs write fields records"
    status: done
    needs: ["f155-gate"]
    docs: ["../../../features/listing-fields-apart.md#what-it-does"]
    description:
      why: "A fields record no merge wrote would never exist, and archives written before F155, or installed from a snapshot of whole partitions, would never gain one."
      what: "A merge writes a row's fields record where it is at most half the whole, after its job's whole records in key order; passes and installs make them, rehomes carry them."
  - id: "f155-walk"
    title: "A walk of fields alone, falling back to the base"
    status: done
    needs: ["f155-writes"]
    docs: ["../../../features/listing-fields-apart.md#what-it-does"]
    description:
      why: "Every walk read a row's whole record, so nothing could read a fields record once a merge had written it."
      what: "A walk of fields alone reads a row's fields record where it has one and its whole record otherwise, a lost or corrupt one read whole and counted; its rows reach no commit."
  - id: "f155-reclaimer"
    title: "The reclaimer walks fields alone"
    status: done
    needs: ["f155-walk"]
    docs: ["../../../features/listing-fields-apart.md#what-it-does"]
    description:
      why: "The reclaimer walked a bucket's `ObjectMeta` rows whole, reading every inline object's bytes when it needed only their entries."
      what: "The reclaimer walks fields alone and reads none of an object's bytes, and each commit it makes still reads its row strongly first."
  - id: "F155"
    title: "F155 A listing's fields kept apart from inline bytes"
    status: done
    needs: ["f155-reclaimer"]
    docs: ["../../../features/listing-fields-apart.md"]
    description:
      why: "A listing reads a bucket's `ObjectMeta` rows, so at the default 16 KiB inline threshold it read every small object's bytes, 58 times the bytes of the fields it wanted."
      what: "A merge writes beside each row of inline objects a fields record without their bytes, which only a walk of fields alone reads; every other reader reads the whole record."
    acceptance:
      - integration: { text: "A merge writes a fields record beside each row of inline objects past twice its fields, after its job's whole records in key order, and none beside smaller ones", test: "shoal/tests/fields_records.rs::a_merge_keeps_a_listings_fields_apart", status: met }
      - integration: { text: "A pass gives an old record its fields record and a cut reads as it did", test: "shoal/tests/fields_records.rs::a_pass_gives_old_records_fields_records_and_a_cut_reads_as_it_did", status: met }
      - integration: { text: "A walk of fields alone hands out every entry from far fewer bytes, its rows never rows to commit", test: "shoal/tests/fields_records.rs::a_fields_walk_reads_less_and_hands_out_every_entry", status: met }
      - unit: { text: "A lost or corrupt fields record is read as its whole record, counted", test: "shoal-core/src/server/tables/walk/reads.rs::a_lost_or_corrupt_fields_record_falls_back_to_its_base", status: met }
      - integration: { text: "No fields record below wire 19, and an install writes them", test: "shoal/tests/cluster_fixture.rs::fields_records_follow_wire_19", status: met }
    performance:
      labels: [Whole, Fields alone]
      note: "Device bytes an entry of a walk of every tablet of the object table, a scan's page a tablet, in process on europa's Optane XFS, one shard, a release build (`what_a_listing_reads_an_entry`, 2026-11-17)."
      metrics:
        - name: device bytes an entry, by inline size
          key: listing-device-bytes
          unit: bytes
          x: inline object (KiB)
          points: [[1, 1670, 691], [16, 17179, 842], [64, 66359, 873]]
  - id: "f155-lab"
    title: "F155 on the lab: X19's listing again, and a put's cost"
    status: done
    needs: ["F155"]
    docs: ["../../../features/listing-fields-apart.md#performance"]
    description:
      why: "In process a fields walk read far fewer device bytes, but a listing's rate at the product's pace on the lab, and what fields records cost a put, were unknown."
      what: "On X19's side cluster a listing of fields alone was faster at every inline size, more the larger the objects, and inline puts and gets stayed within their ranges either side."
    acceptance:
      - feature: { text: "Every entry of every bucket is listed whole and of fields alone in every round, every page of a fields walk saying so (prediction 1)", status: met }
      - performance: { text: "A put of 1 KiB and of 16 KiB inline objects, one and sixteen in flight, within its ranges either side of F155 (prediction 8)", status: met }
      - performance: { text: "A get of the same within its ranges either side (prediction 9)", status: met }
    performance:
      labels: [Whole, Fields alone]
      note: "X19's side cluster again on F155's code with X19's listing driver (branch `listing-fields-lab`, 19dd1a2e, never merged), a scan's page a tablet, eight in flight, at the product's pace; L1k and L16k hold 262,144 objects, sixty-four a tablet, and L64k 16,384, four a tablet. Medians of four rounds, whole and fields alone alternating by round; the ranges and the put's A/B are on the feature page (2026-11-17). Device bytes are the member's whole NVMe's."
      metrics:
        - name: titan, entries listed a second, by inline size
          key: listing-rate-titan
          unit: entries/s
          x: inline object (KiB)
          better: higher
          points: [[1, 7751, 10448], [16, 1871, 4987], [64, 585, 3272]]
        - name: europa, entries listed a second, by inline size
          key: listing-rate-europa
          unit: entries/s
          x: inline object (KiB)
          better: higher
          points: [[1, 51591, 71559], [16, 5996, 26016], [64, 1599, 19474]]
        - name: titan, device bytes an entry, by inline size
          key: listing-device-bytes-titan
          unit: bytes
          x: inline object (KiB)
          better: lower
          points: [[1, 2555, 1428], [16, 18531, 1701], [64, 67284, 715]]
        - name: europa, device bytes an entry, by inline size
          key: listing-device-bytes-europa
          unit: bytes
          x: inline object (KiB)
          better: lower
          points: [[1, 2007, 980], [16, 18565, 2167], [64, 66235, 699]]
---
# A listing's fields kept apart from inline bytes

X19's decision before [M26](../milestones.md#m26-listing-a-buckets-objects), built as
[F155](../../../features/listing-fields-apart.md) on 2026-11-17. Items 424 to 427, found on the way, are the object
storage plan's.
