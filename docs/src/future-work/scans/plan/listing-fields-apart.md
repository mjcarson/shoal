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
  - id: "f155-hook"
    title: "A row that keeps bytes apart, and wire 19"
    status: done
    needs: ["f155-chains"]
    docs: ["../../../features/listing-fields-apart.md#what-it-does"]
  - id: "f155-gate"
    title: "The gate, decided before a shard makes its tables"
    status: done
    needs: ["f155-hook"]
    docs: ["../../../features/listing-fields-apart.md#what-it-does"]
  - id: "f155-writes"
    title: "Merges, passes and installs write fields records"
    status: done
    needs: ["f155-gate"]
    docs: ["../../../features/listing-fields-apart.md#what-it-does"]
  - id: "f155-walk"
    title: "A walk of fields alone, falling back to the base"
    status: done
    needs: ["f155-writes"]
    docs: ["../../../features/listing-fields-apart.md#what-it-does"]
  - id: "f155-reclaimer"
    title: "The reclaimer walks fields alone"
    status: done
    needs: ["f155-walk"]
    docs: ["../../../features/listing-fields-apart.md#what-it-does"]
  - id: "F155"
    title: "F155 A listing's fields kept apart from inline bytes"
    status: done
    needs: ["f155-reclaimer"]
    docs: ["../../../features/listing-fields-apart.md"]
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
    status: in-progress
    needs: ["F155"]
    docs: ["../../../features/listing-fields-apart.md#performance"]
---
# A listing's fields kept apart from inline bytes

X19's decision before [M26](../milestones.md#m26-listing-a-buckets-objects), built as
[F155](../../../features/listing-fields-apart.md) on 2026-11-17. Items 424 to 427, found on the way, are the object
storage plan's.
