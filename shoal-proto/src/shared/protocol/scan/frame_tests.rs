//! Tests of a scan's page, its answer and its resume token as bytes

use uuid::Uuid;

use super::frames::*;
use super::token::*;
use crate::shared::aggregates::{AggregateOp, AggregateTerm, Number, TermValue};
use crate::shared::levels::{LatencyLevel, RequestKind};
use crate::shared::groups::{GroupAsk, GroupColumn, GroupOp, GROUP_ASK_BYTES};
use crate::shared::partitions::PARTITION_LAYOUT;
use crate::shared::placement::{tablet_range, TABLET_COUNT};
use crate::shared::protocol::error::ErrorCode;
use crate::shared::protocol::read::ReadLevel;
use crate::shared::protocol::{Flags, Header, MessageType, ProtocolError, HEADER_LEN, QUERY_ID_LEN};

/// The frame bound these tests encode under
const MAX_FRAME: u32 = 16 * 1024 * 1024;

/// A v7 UUID that differs by a number
///
/// # Arguments
///
/// * `n` - The number
fn v7(n: u8) -> Uuid {
    let mut bytes = [n; 16];
    // the version nibble and the variant bits of a v7 id
    bytes[6] = 0x70 | (n & 0x0f);
    bytes[8] = 0x80 | (n & 0x3f);
    Uuid::from_bytes(bytes)
}

/// A page over tablets 3, 4 and 4095 that left 3 and 4 part way, one inside a partition
fn page() -> ScanPage {
    ScanPage {
        page: v7(1),
        scan: v7(2),
        target: 0x1111_2222_3333_4444,
        fingerprint: 0x5555_6666_7777_8888,
        layout: PARTITION_LAYOUT,
        kind: ScanTarget::Table,
        level: Some(ReadLevel::Quorum),
        latency: None,
        body: ScanBody::Partitions,
        tablet_bits: 12,
        groups: true,
        rows: 500,
        answer_bytes: 2 * 1024 * 1024,
        work: 3 * 1024 * 1024,
        deadline_ms: 250,
        tablets: [3u16, 4, 4095].into_iter().collect(),
        cursors: vec![
            ScanCursor::past(tablet_range(3).0 + 9),
            ScanCursor {
                key: tablet_range(4).0 + 7,
                position: vec![0xaa; 21],
            },
        ],
        terms: Vec::new(),
        floors: vec![
            ScanFloor {
                group: 10,
                boundary: 100,
            },
            ScanFloor {
                group: 20,
                boundary: 200,
            },
        ],
        spec: vec![0xcd; 48].into(),
    }
}

/// The answer a page over tablets 3, 4 and 4095 might get: 4095 refused, stopped inside tablet 4
fn answer() -> ScanAnswer {
    ScanAnswer {
        page: v7(1),
        ended: ScanEnded::AnswerBytes,
        body: ScanBody::Partitions,
        tablet_bits: 12,
        reached: Some(tablet_range(4).0 + 77),
        position: vec![0xbb; 5],
        groups: vec![ScanFloor {
            group: 10,
            boundary: 101,
        }],
        refusals: vec![ScanRefusal {
            tablet: 4095,
            code: ErrorCode::HostedElsewhere,
        }],
        map: Some(vec![0, 0, SCAN_MAP_REFUSED]),
        values: Vec::new(),
        chunks: 3,
        layout: PARTITION_LAYOUT,
        body_len: 4096,
        partitions_out: 2,
        rows_out: 40,
        partitions_read: 2,
        rows_read: 40,
        from_memory: 1000,
        from_archives: 3000,
        on_shard_us: 1234,
    }
}

/// The page of an aggregate over tablets 3, 4 and 4095: a count and three terms over two fields, filtered
fn aggregate_page() -> ScanPage {
    let mut asked = page();
    asked.body = ScanBody::Aggregate;
    asked.layout = 0;
    asked.rows = 0;
    asked.answer_bytes = 0;
    asked.terms = vec![
        AggregateTerm {
            op: AggregateOp::Sum,
            field: 2,
        },
        AggregateTerm {
            op: AggregateOp::Min,
            field: 2,
        },
        AggregateTerm {
            op: AggregateOp::Max,
            field: 9,
        },
    ];
    asked
}

/// The answer an aggregate's page might get: 4095 refused, stopped inside tablet 4, its count and three
/// values in its frame and no body
fn aggregate_answer() -> ScanAnswer {
    let mut answered = answer();
    answered.body = ScanBody::Aggregate;
    answered.layout = 0;
    answered.chunks = 0;
    answered.body_len = 0;
    answered.partitions_out = 0;
    answered.values = vec![
        TermValue {
            counted: 38,
            value: Some(Number::Int(-1_000_000)),
        },
        TermValue {
            counted: 38,
            value: Some(Number::Int(-77)),
        },
        TermValue {
            counted: 12,
            value: Some(Number::Float(2.5)),
        },
    ];
    answered
}

/// A token of a scan that left tablets 3, 4 and 4095 unfinished
fn token() -> ScanToken {
    let page = page();
    ScanToken {
        scan: page.scan,
        identity: identity(),
        unfinished: page.tablets.clone(),
        cursors: page.cursors.clone(),
        floors: page.floors,
    }
}

/// What the scan the token was taken from is
fn identity() -> ScanIdentity {
    ScanIdentity {
        kind: ScanTarget::Table,
        level: Some(ReadLevel::Quorum),
        body: ScanBody::Partitions,
        cluster: Uuid::nil(),
        target: 0x1111_2222_3333_4444,
        fingerprint: 0x5555_6666_7777_8888,
        spec_digest: 0x9999_aaaa_bbbb_cccc,
        layout: PARTITION_LAYOUT,
    }
}

/// Decode a page's whole frame as a server does
///
/// # Arguments
///
/// * `frame` - The frame, header first
fn read_page(frame: &[u8]) -> Result<ScanPage, ProtocolError> {
    let header = Header::decode(
        frame[..HEADER_LEN].try_into().expect("a header"),
        MAX_FRAME,
    )?;
    ScanPage::decode(&header, &frame[HEADER_LEN..])
}

/// Decode an answer's whole frame as a client does
///
/// # Arguments
///
/// * `frame` - The frame, header first
fn read_answer(frame: &[u8]) -> Result<ScanAnswer, ProtocolError> {
    let header = Header::decode(
        frame[..HEADER_LEN].try_into().expect("a header"),
        MAX_FRAME,
    )?;
    let id = Uuid::from_slice(&frame[HEADER_LEN..HEADER_LEN + QUERY_ID_LEN]).expect("an id");
    ScanAnswer::decode(&header, id, &frame[HEADER_LEN + QUERY_ID_LEN..])
}

/// Every field of both heads and of a token's sits at the offset W4 fixed for it
///
/// The heads are not archives, so nothing but this holds a field to its place: a field moved, or
/// widened, would still round trip through this build's own decoder.
#[test]
fn the_scan_frames_heads_are_pinned_by_their_bytes() {
    // a page: its header, then the head byte by byte
    let asked = page();
    let frame = asked.encode(MAX_FRAME).unwrap();
    assert_eq!(frame[1], 32, "a page is message type 32");
    assert_eq!(MessageType::ScanPage.as_byte(), 32);
    let head = &frame[HEADER_LEN..];
    assert_eq!(&head[0..16], asked.page.as_bytes());
    assert_eq!(&head[16..32], asked.scan.as_bytes());
    assert_eq!(&head[32..40], &0x1111_2222_3333_4444u64.to_le_bytes());
    assert_eq!(&head[40..48], &0x5555_6666_7777_8888u64.to_le_bytes());
    assert_eq!(&head[48..56], &PARTITION_LAYOUT.to_le_bytes());
    assert_eq!(head[56], 1, "the target kind: a table");
    assert_eq!(head[57], 2, "the level: quorum");
    assert_eq!(head[58], 1, "the body: partitions");
    assert_eq!(head[59], 12, "the tablet bits");
    assert_eq!(&head[60..62], &1u16.to_le_bytes(), "the flags: GROUPS");
    assert_eq!(&head[62..64], &2u16.to_le_bytes(), "the cursors");
    assert_eq!(&head[64..66], &2u16.to_le_bytes(), "the floors");
    assert_eq!(&head[66..68], &[0, 0]);
    assert_eq!(&head[68..72], &500u32.to_le_bytes());
    assert_eq!(&head[72..76], &(2u32 * 1024 * 1024).to_le_bytes());
    assert_eq!(&head[76..80], &(3u32 * 1024 * 1024).to_le_bytes());
    assert_eq!(&head[80..84], &250u32.to_le_bytes());
    assert_eq!(&head[84..88], &48u32.to_le_bytes());
    assert_eq!(&head[88..96], &[0u8; 8]);
    assert_eq!(SCAN_PAGE_HEAD_LEN, 96);
    // the bitmap: tablet t at bit t % 8 of byte t / 8
    let tablets = &head[96..96 + 512];
    assert_eq!(tablets[0], 0b0001_1000);
    assert_eq!(tablets[511], 0b1000_0000);
    assert_eq!(tablets.iter().map(|byte| byte.count_ones()).sum::<u32>(), 3);
    // the cursors: a key, its position's length, no flag, four reserved bytes
    let cursors = &head[608..640];
    assert_eq!(&cursors[0..8], &(tablet_range(3).0 + 9).to_le_bytes());
    assert_eq!(&cursors[8..16], &[0u8; 8]);
    assert_eq!(&cursors[16..24], &(tablet_range(4).0 + 7).to_le_bytes());
    assert_eq!(&cursors[24..26], &21u16.to_le_bytes());
    assert_eq!(&cursors[26..32], &[0u8; 6]);
    // the floors: a group and its boundary
    let floors = &head[640..672];
    assert_eq!(&floors[0..8], &10u64.to_le_bytes());
    assert_eq!(&floors[8..16], &100u64.to_le_bytes());
    assert_eq!(&floors[16..24], &20u64.to_le_bytes());
    // the positions padded to sixteen, then the spec at a multiple of sixteen
    assert_eq!(&head[672..693], &[0xaa; 21]);
    assert_eq!(&head[693..704], &[0u8; 11]);
    assert_eq!(&head[704..752], &[0xcd; 48]);
    assert_eq!(head.len(), 752);
    assert_eq!(704 % 16, 0);
    // the most a page's frame can be, which a server holds a frame to before it reads it
    assert_eq!(
        MAX_SCAN_PAGE_FRAME,
        96 + 512 + 64 * 16 + 255 * 16 + 64 * 1024 + 16 * 4 + 64 * 1024
    );

    // an answer: its header, the page's id, then the head
    let answered = answer();
    let frame = answered.encode(MAX_FRAME).unwrap();
    assert_eq!(frame[1], 33, "an answer is message type 33");
    let header = Header::decode(frame[..HEADER_LEN].try_into().unwrap(), MAX_FRAME).unwrap();
    assert!(header.flags.contains(Flags::STREAMED), "a body opens a stream");
    assert_eq!(&frame[HEADER_LEN..HEADER_LEN + 16], answered.page.as_bytes());
    let head = &frame[HEADER_LEN + 16..];
    assert_eq!(head[0], 2, "ended: answer bytes");
    assert_eq!(head[1], 1, "the body: partitions");
    assert_eq!(head[2], 12, "the tablet bits");
    assert_eq!(head[3], 0b11, "the flags: REACHED and MAP");
    assert_eq!(&head[4..6], &1u16.to_le_bytes(), "the groups");
    assert_eq!(&head[6..8], &1u16.to_le_bytes(), "the refusals");
    assert_eq!(&head[8..10], &3u16.to_le_bytes(), "the map");
    assert_eq!(&head[10..12], &5u16.to_le_bytes(), "the position's length");
    assert_eq!(&head[12..16], &3u32.to_le_bytes(), "the chunks");
    assert_eq!(&head[16..24], &(tablet_range(4).0 + 77).to_le_bytes());
    assert_eq!(&head[24..32], &PARTITION_LAYOUT.to_le_bytes());
    assert_eq!(&head[32..40], &4096u64.to_le_bytes());
    assert_eq!(&head[40..44], &2u32.to_le_bytes());
    assert_eq!(&head[44..48], &40u32.to_le_bytes());
    assert_eq!(&head[48..52], &2u32.to_le_bytes());
    assert_eq!(&head[52..56], &40u32.to_le_bytes());
    assert_eq!(&head[56..64], &1000u64.to_le_bytes());
    assert_eq!(&head[64..72], &3000u64.to_le_bytes());
    assert_eq!(&head[72..76], &1234u32.to_le_bytes());
    assert_eq!(&head[76..80], &[0u8; 4]);
    assert_eq!(SCAN_ANSWER_HEAD_LEN, 80);
    // the groups, the refusals, the map padded to eight, the position
    assert_eq!(&head[80..88], &10u64.to_le_bytes());
    assert_eq!(&head[88..96], &101u64.to_le_bytes());
    assert_eq!(&head[96..98], &4095u16.to_le_bytes());
    assert_eq!(&head[98..100], &58u16.to_le_bytes(), "HostedElsewhere");
    assert_eq!(&head[100..108], &[0, 0, 255, 0, 0, 0, 0, 0]);
    assert_eq!(&head[108..113], &[0xbb; 5]);
    assert_eq!(head.len(), 113);
    // the most an answer's frame can be: its head and every section full
    assert_eq!(
        MAX_SCAN_ANSWER_FRAME,
        80 + 255 * 16 + 4096 * 4 + 4096 + 16 * 32 + 1024
    );

    // a token: its head, the bitmap, the sections, the check
    let kept = token().encode();
    assert_eq!(&kept[0..4], b"SHSC");
    assert_eq!(kept[4], 1, "the version");
    assert_eq!(kept[5], 1, "the target kind");
    assert_eq!(kept[6], 2, "the level");
    assert_eq!(kept[7], 1, "the body");
    assert_eq!(kept[8], 12, "the tablet bits");
    assert_eq!(kept[9], 0, "no flag");
    assert_eq!(&kept[10..12], &2u16.to_le_bytes());
    assert_eq!(&kept[12..14], &2u16.to_le_bytes());
    assert_eq!(&kept[14..16], &[0, 0]);
    assert_eq!(&kept[16..32], v7(2).as_bytes());
    assert_eq!(&kept[32..48], Uuid::nil().as_bytes());
    assert_eq!(&kept[48..56], &0x1111_2222_3333_4444u64.to_le_bytes());
    assert_eq!(&kept[56..64], &0x5555_6666_7777_8888u64.to_le_bytes());
    assert_eq!(&kept[64..72], &0x9999_aaaa_bbbb_ccccu64.to_le_bytes());
    assert_eq!(&kept[72..80], &PARTITION_LAYOUT.to_le_bytes());
    assert_eq!(kept[80], 0b0001_1000);
    assert_eq!(kept[591], 0b1000_0000);
    // 600 bytes, and 16 a cursor and a floor, and the one position padded to sixteen
    assert_eq!(TOKEN_MIN_LEN, 600);
    assert_eq!(kept.len(), 600 + 2 * 16 + 2 * 16 + 32);
    let check = crate::shared::checksum::crc64(&kept[..kept.len() - 8]);
    assert_eq!(&kept[kept.len() - 8..], &check.to_le_bytes());
}

/// A page, an answer and a token read back as they were written, positions and all
#[test]
fn scan_frames_round_trip() {
    let asked = page();
    assert_eq!(read_page(&asked.encode(MAX_FRAME).unwrap()).unwrap(), asked);
    let answered = answer();
    assert_eq!(
        read_answer(&answered.encode(MAX_FRAME).unwrap()).unwrap(),
        answered
    );
    let kept = token();
    assert_eq!(ScanToken::decode(&kept.encode()).unwrap(), kept);
    // the least of each: a page in rows with no cursor, an answer that covered nothing
    let mut least = page();
    least.body = ScanBody::Rows;
    least.layout = 0;
    least.level = None;
    least.groups = false;
    least.cursors.clear();
    least.floors.clear();
    least.spec.clear();
    let frame = least.encode(MAX_FRAME).unwrap();
    assert_eq!(frame.len(), HEADER_LEN + 96 + 512);
    assert_eq!(read_page(&frame).unwrap(), least);
    let nothing = ScanAnswer::empty(v7(1), ScanBody::Rows, ScanEnded::Deadline);
    let frame = nothing.encode(MAX_FRAME).unwrap();
    assert_eq!(frame.len(), HEADER_LEN + 16 + 80, "an answer of 104 bytes");
    let header = Header::decode(frame[..HEADER_LEN].try_into().unwrap(), MAX_FRAME).unwrap();
    assert!(!header.flags.contains(Flags::STREAMED));
    assert_eq!(read_answer(&frame).unwrap(), nothing);
}

/// A page's defaults stand in for the bounds it names none of
#[test]
fn a_page_naming_no_bound_takes_the_defaults() {
    let mut asked = page();
    asked.rows = 0;
    asked.answer_bytes = 0;
    asked.work = 0;
    assert_eq!(asked.rows_bound(), 1000);
    assert_eq!(asked.answer_bound(), 1024 * 1024);
    assert_eq!(asked.work_bound(), 4 * 1024 * 1024);
    assert_eq!(asked.refusal(), None);
    assert_eq!(page().rows_bound(), 500);
}

/// A listing's page is asked of a node in rows with no spec, and refused by name with a spec, in
/// partitions or as an aggregate, never as a broken frame
/// ([F158](../../../../../docs/src/features/bucket-listing-on-the-shard.md))
#[test]
fn a_listings_page_takes_no_spec_partitions_or_terms() {
    // a listing: a bucket's id, in rows, with no spec
    let listing = || {
        let mut asked = page();
        asked.kind = ScanTarget::Listing;
        asked.body = ScanBody::Rows;
        asked.layout = 0;
        asked.spec = bytes::Bytes::new();
        asked
    };
    let read = read_page(&listing().encode(MAX_FRAME).unwrap()).unwrap();
    assert_eq!((read.kind, read.refusal()), (ScanTarget::Listing, None));
    // a filter or a projection
    let mut asked = listing();
    asked.spec = vec![0xcd; 48].into();
    let read = read_page(&asked.encode(MAX_FRAME).unwrap()).unwrap();
    assert_eq!(read.refusal().map(|(code, _)| code), Some(ErrorCode::InvalidRequest));
    // partitions
    let mut asked = listing();
    (asked.body, asked.layout) = (ScanBody::Partitions, PARTITION_LAYOUT);
    let read = read_page(&asked.encode(MAX_FRAME).unwrap()).unwrap();
    assert_eq!(read.refusal().map(|(code, _)| code), Some(ErrorCode::InvalidRequest));
    // an aggregate's count
    let mut asked = listing();
    (asked.body, asked.rows, asked.answer_bytes) = (ScanBody::Aggregate, 0, 0);
    let read = read_page(&asked.encode(MAX_FRAME).unwrap()).unwrap();
    assert_eq!(read.refusal().map(|(code, _)| code), Some(ErrorCode::InvalidRequest));
}

/// An ordered page reads one tablet's range, in entries or rows, at most one cursor at its tablet's first
/// key holding a position its bounds hold, and is refused by name otherwise, never as a broken frame
/// ([F166](../../../../../docs/src/features/ordered-pages.md))
#[test]
fn an_ordered_page_reads_one_tablets_range() {
    use crate::shared::ordered::OrderedSpec;
    let spec = OrderedSpec {
        lower: vec![0, 4, 1],
        upper: vec![0, 4, 2],
        rows: None,
    };
    // tablet 4's range of value 1, in entries, from its start
    let ordered = || {
        let mut asked = page();
        asked.kind = ScanTarget::Ordered;
        asked.body = ScanBody::Rows;
        asked.layout = 0;
        asked.tablets = [4u16].into_iter().collect();
        asked.cursors = Vec::new();
        asked.spec = spec.encode().into();
        asked
    };
    let refused = |asked: ScanPage| {
        let read = read_page(&asked.encode(MAX_FRAME).unwrap()).unwrap();
        read.refusal().map(|(code, _)| code)
    };
    let read = read_page(&ordered().encode(MAX_FRAME).unwrap()).unwrap();
    assert_eq!((read.kind, read.refusal()), (ScanTarget::Ordered, None));
    // resumed at a position its bounds hold, and in rows
    let mut asked = ordered();
    asked.cursors = vec![ScanCursor {
        key: tablet_range(4).0,
        position: vec![0, 4, 1, 7],
    }];
    assert_eq!(refused(asked), None);
    let mut asked = ordered();
    asked.spec = OrderedSpec { rows: Some(vec![0xcd; 48]), ..spec.clone() }.encode().into();
    assert_eq!(refused(asked), None);
    // two tablets, bounds in another tablet, bounds that cannot be read
    let mut asked = ordered();
    asked.tablets = [4u16, 5].into_iter().collect();
    assert_eq!(refused(asked), Some(ErrorCode::InvalidRequest));
    let mut asked = ordered();
    asked.tablets = [5u16].into_iter().collect();
    assert_eq!(refused(asked), Some(ErrorCode::InvalidRequest));
    let mut asked = ordered();
    asked.spec = vec![0xcd; 48].into();
    assert_eq!(refused(asked), Some(ErrorCode::InvalidRequest));
    // a cursor off its tablet's first key, with no position, or outside the bounds
    for cursor in [
        ScanCursor { key: tablet_range(4).0 + 1, position: vec![0, 4, 1, 7] },
        ScanCursor::past(tablet_range(4).0),
        ScanCursor { key: tablet_range(4).0, position: vec![0, 4, 2] },
    ] {
        let mut asked = ordered();
        asked.cursors = vec![cursor];
        assert_eq!(refused(asked), Some(ErrorCode::InvalidRequest));
    }
    // partitions, or an aggregate
    let mut asked = ordered();
    (asked.body, asked.layout) = (ScanBody::Partitions, PARTITION_LAYOUT);
    assert_eq!(refused(asked), Some(ErrorCode::InvalidRequest));
    let mut asked = ordered();
    (asked.body, asked.rows, asked.answer_bytes) = (ScanBody::Aggregate, 0, 0);
    assert_eq!(refused(asked), Some(ErrorCode::InvalidRequest));
}

/// A well formed page no node of this build serves is refused by name, never as a broken frame
#[test]
fn a_page_this_build_does_not_serve_is_refused_by_name() {
    // a bound past its most
    for past in [
        |page: &mut ScanPage| page.rows = SCAN_MAX_ROWS + 1,
        |page: &mut ScanPage| page.answer_bytes = SCAN_MAX_ANSWER_BYTES + 1,
        |page: &mut ScanPage| page.work = SCAN_MAX_WORK_BYTES + 1,
    ] {
        let mut asked = page();
        past(&mut asked);
        let read = read_page(&asked.encode(MAX_FRAME).unwrap()).unwrap();
        assert_eq!(read.refusal().map(|(code, _)| code), Some(ErrorCode::InvalidRequest));
    }
    // a layout the node does not write, before anything is read
    let mut asked = page();
    asked.layout = PARTITION_LAYOUT ^ 1;
    let read = read_page(&asked.encode(MAX_FRAME).unwrap()).unwrap();
    assert_eq!(read.refusal().map(|(code, _)| code), Some(ErrorCode::UnknownLayout));
    // tablets cut by another count of bits: read no further than the head, whatever follows it
    let mut frame = page().encode(MAX_FRAME).unwrap();
    frame[HEADER_LEN + 59] = 13;
    let read = read_page(&frame).unwrap();
    assert!(read.tablets.is_empty() && read.cursors.is_empty() && read.spec.is_empty());
    assert_eq!(read.refusal().map(|(code, _)| code), Some(ErrorCode::InvalidRequest));
    // and the largest bounds a page may ask are served
    let mut asked = page();
    asked.rows = SCAN_MAX_ROWS;
    asked.answer_bytes = SCAN_MAX_ANSWER_BYTES;
    asked.work = SCAN_MAX_WORK_BYTES;
    assert_eq!(asked.refusal(), None);
}

/// Each way a page's frame cannot be right is refused as a malformed frame
#[test]
fn a_page_that_cannot_be_right_is_malformed() {
    /// Whether a page's frame, changed, is refused as malformed
    fn malformed(change: impl FnOnce(&mut Vec<u8>)) -> bool {
        let mut frame = page().encode(MAX_FRAME).unwrap();
        change(&mut frame);
        // the header's length follows the frame's, so only the body is judged
        let len = (frame.len() - HEADER_LEN) as u32;
        frame[4..8].copy_from_slice(&len.to_le_bytes());
        matches!(
            read_page(&frame),
            Err(ProtocolError::MalformedScan(_) | ProtocolError::BodyTooShort { .. })
        )
    }
    let head = HEADER_LEN;
    // the unchanged frame is read
    assert!(!malformed(|_| {}));
    // a reserved byte, a flag this build does not read, a header flag
    for at in [66, 67, 88, 95] {
        assert!(malformed(|frame| frame[head + at] = 1), "reserved byte {at}");
    }
    assert!(malformed(|frame| frame[head + 60] |= 2));
    assert!(malformed(|frame| frame[head + 61] = 1));
    assert!(malformed(|frame| frame[2] |= 0x80));
    // a kind, a level or a body nothing reads
    assert!(malformed(|frame| frame[head + 56] = 4));
    assert!(malformed(|frame| frame[head + 58] = 3));
    assert!(read_page(&{
        let mut frame = page().encode(MAX_FRAME).unwrap();
        frame[head + 57] = 9;
        frame
    })
    .is_err());
    // a count past its cap, before anything is sized by it
    assert!(malformed(|frame| frame[head + 62..head + 64].copy_from_slice(&65u16.to_le_bytes())));
    assert!(malformed(|frame| frame[head + 64..head + 66].copy_from_slice(&256u16.to_le_bytes())));
    assert!(malformed(|frame| {
        frame[head + 84..head + 88].copy_from_slice(&(64 * 1024 + 1u32).to_le_bytes());
    }));
    // sections that do not fill the frame: a byte more, a byte fewer, a count that claims more
    assert!(malformed(|frame| frame.push(0)));
    assert!(malformed(|frame| {
        frame.pop();
    }));
    assert!(malformed(|frame| frame[head + 62] = 3));
    assert!(malformed(|frame| frame.truncate(head + 95)));
    assert!(malformed(|frame| frame.truncate(head + 96 + 100)));
    // an id that is not a v7 UUID
    assert!(malformed(|frame| frame[head + 6] = 0x40));
    assert!(malformed(|frame| frame[head + 16 + 6] = 0x40));
    // a layout named with rows, or none with partitions
    assert!(malformed(|frame| frame[head + 58] = 0));
    assert!(malformed(|frame| frame[head + 48..head + 56].fill(0)));
    // no tablet at all
    assert!(malformed(|frame| frame[head + 96..head + 608].fill(0)));
    // a cursor in a tablet the page does not name, cursors out of order, two in one tablet
    assert!(malformed(|frame| frame[head + 96] = 0b0001_0000));
    assert!(malformed(|frame| {
        let (first, second) = frame[head + 608..head + 640].split_at_mut(16);
        first[..8].swap_with_slice(&mut second[..8]);
    }));
    assert!(malformed(|frame| {
        let key = (tablet_range(3).0 + 10).to_le_bytes();
        frame[head + 624..head + 632].copy_from_slice(&key);
    }));
    // a cursor's flag or reserved byte, a position past its cap, padding that is not zeros
    assert!(malformed(|frame| frame[head + 608 + 10] = 1));
    assert!(malformed(|frame| frame[head + 608 + 15] = 1));
    assert!(malformed(|frame| {
        frame[head + 624 + 8..head + 624 + 10].copy_from_slice(&1025u16.to_le_bytes());
    }));
    assert!(malformed(|frame| frame[head + 700] = 1));
    // floors out of order, or naming a group twice
    assert!(malformed(|frame| frame[head + 656..head + 664].copy_from_slice(&10u64.to_le_bytes())));
    assert!(malformed(|frame| frame[head + 656..head + 664].copy_from_slice(&9u64.to_le_bytes())));
    // and a client of this build writes none of them
    let mut asked = page();
    asked.cursors.reverse();
    assert!(asked.encode(MAX_FRAME).is_err());
    let mut asked = page();
    asked.page = Uuid::from_u128(7);
    assert!(asked.encode(MAX_FRAME).is_err());
    let mut asked = page();
    asked.tablets = TabletSet::new();
    asked.cursors.clear();
    assert!(asked.encode(MAX_FRAME).is_err());
    let mut asked = page();
    asked.spec = vec![0; SCAN_MAX_SPEC_BYTES + 1].into();
    assert!(asked.encode(MAX_FRAME).is_err());
}

/// A page's latency level rides its header's flags and reads back, every level and none, and any other header flag
/// still ends the connection (F173)
#[test]
fn a_pages_latency_level_rides_its_header_and_nothing_else_does() {
    for level in LatencyLevel::ALL.map(Some).into_iter().chain([None]) {
        let mut asked = page();
        asked.latency = level;
        let frame = asked.encode(MAX_FRAME).unwrap();
        // the header names the level alone, and the head is the head the page always wrote
        let flags = Flags::from_bits(u16::from_le_bytes([frame[2], frame[3]]));
        assert_eq!(flags, LatencyLevel::flags(level));
        assert_eq!(frame[HEADER_LEN..], page().encode(MAX_FRAME).unwrap()[HEADER_LEN..]);
        // and the page reads back with it
        assert_eq!(read_page(&frame).unwrap(), asked);
        // a flag beside it that no page carries is still a frame that cannot be right
        for other in [Flags::STREAMED, Flags::from_bits(1 << 11), Flags::TRACE_CONTEXT] {
            let mut bad = frame.clone();
            let bits = flags.union(other).bits().to_le_bytes();
            bad[2..4].copy_from_slice(&bits);
            assert!(matches!(read_page(&bad), Err(ProtocolError::MalformedScan(_))), "{other:?} beside {level:?}");
        }
    }
}

/// A page's latency level is the one it names, or else its kind's default: Standard for an ordered page, and
/// Bulk for a whole scan's, an aggregate's and a listing's, which both ends read it by
/// ([F177](../../../../../docs/src/features/latency-levels-at-a-link.md))
#[test]
fn a_pages_level_is_its_own_or_its_kinds_default() {
    // a page of each kind
    let mut ordered = page();
    ordered.kind = ScanTarget::Ordered;
    let mut listing = page();
    listing.kind = ScanTarget::Listing;
    for (asked, kind, default) in [
        (page(), RequestKind::Scan, LatencyLevel::Bulk),
        (aggregate_page(), RequestKind::Aggregate, LatencyLevel::Bulk),
        (listing, RequestKind::Listing, LatencyLevel::Bulk),
        (ordered, RequestKind::Ordered, LatencyLevel::Standard),
    ] {
        // the kind of request it is, and its kind's level while it names none
        assert_eq!(asked.request_kind(), kind);
        assert_eq!(asked.latency_level(), default, "{kind:?}");
        // and a level it names, whatever its kind
        for level in LatencyLevel::ALL {
            let mut named = asked.clone();
            named.latency = Some(level);
            assert_eq!(named.latency_level(), level, "{kind:?} at {level:?}");
        }
    }
}

/// Each way an answer's frame cannot be right is refused as a malformed frame
#[test]
fn an_answer_that_cannot_be_right_is_malformed() {
    /// Whether an answer's frame, changed, is refused as malformed
    fn malformed(change: impl FnOnce(&mut Vec<u8>)) -> bool {
        let mut frame = answer().encode(MAX_FRAME).unwrap();
        change(&mut frame);
        let len = (frame.len() - HEADER_LEN) as u32;
        frame[4..8].copy_from_slice(&len.to_le_bytes());
        matches!(
            read_answer(&frame),
            Err(ProtocolError::MalformedScan(_) | ProtocolError::BodyTooShort { .. })
        )
    }
    let head = HEADER_LEN + 16;
    assert!(!malformed(|_| {}));
    // an end or a body nothing reads, a flag, a reserved byte, a header flag
    assert!(malformed(|frame| frame[head] = 0));
    assert!(malformed(|frame| frame[head] = 7));
    assert!(malformed(|frame| frame[head + 1] = 3));
    assert!(malformed(|frame| frame[head + 3] |= 4));
    assert!(malformed(|frame| frame[head + 79] = 1));
    assert!(malformed(|frame| frame[2] |= 0x40));
    // a stream opened exactly when there is a body
    assert!(malformed(|frame| frame[2] = 0));
    // counts past their caps, a map counted without its flag, sections that do not fill
    assert!(malformed(|frame| frame[head + 4..head + 6].copy_from_slice(&256u16.to_le_bytes())));
    assert!(malformed(|frame| frame[head + 6..head + 8].copy_from_slice(&4097u16.to_le_bytes())));
    assert!(malformed(|frame| frame[head + 10..head + 12].copy_from_slice(&1025u16.to_le_bytes())));
    assert!(malformed(|frame| frame[head + 3] = 1));
    assert!(malformed(|frame| frame.push(0)));
    assert!(malformed(|frame| {
        frame.pop();
    }));
    assert!(malformed(|frame| frame.truncate(head + 40)));
    // map padding that is not zeros, a map entry naming no group
    assert!(malformed(|frame| frame[head + 105] = 1));
    assert!(malformed(|frame| frame[head + 100] = 1));
    // a refusal for a reason a tablet is not refused for, or of no tablet
    assert!(malformed(|frame| frame[head + 98..head + 100].copy_from_slice(&60u16.to_le_bytes())));
    assert!(malformed(|frame| frame[head + 96..head + 98].copy_from_slice(&4096u16.to_le_bytes())));
    // a layout without partitions, chunks without a body, more chunks than the body holds
    assert!(malformed(|frame| frame[head + 24..head + 32].fill(0)));
    assert!(malformed(|frame| frame[head + 12..head + 16].fill(0)));
    assert!(malformed(|frame| frame[head + 12..head + 16].copy_from_slice(&86u32.to_le_bytes())));
    // a key named without its flag, rows of a page that covered nothing
    assert!(malformed(|frame| frame[head + 3] = 2));
    // and a server of this build writes none of them
    let mut answered = answer();
    answered.refusals.push(ScanRefusal {
        tablet: 5,
        code: ErrorCode::Unavailable,
    });
    assert!(answered.encode(MAX_FRAME).is_err(), "refusals out of order");
    let mut answered = answer();
    answered.reached = None;
    assert!(answered.encode(MAX_FRAME).is_err(), "rows of nothing covered");
}

/// A client holds an answer to the page it asked before it allocates for its body
#[test]
fn an_answer_is_checked_against_its_page() {
    let asked = page();
    let max_body = u64::from(SCAN_MAX_ANSWER_BYTES);
    assert_eq!(answer().check_against(&asked, max_body), Ok(()));
    /// Whether an answer, changed, is refused for its page
    fn refused(change: impl FnOnce(&mut ScanAnswer)) -> bool {
        let mut answered = answer();
        change(&mut answered);
        answered
            .check_against(&page(), u64::from(SCAN_MAX_ANSWER_BYTES))
            .is_err()
    }
    assert!(refused(|answer| answer.page = v7(9)));
    assert!(refused(|answer| answer.tablet_bits = 13));
    assert!(refused(|answer| answer.layout ^= 1));
    assert!(refused(|answer| answer.body_len = u64::from(SCAN_MAX_ANSWER_BYTES) + 1));
    // a body of another kind than was asked
    assert!(refused(|answer| {
        answer.body = ScanBody::Rows;
        answer.layout = 0;
    }));
    // a refusal of a tablet the page did not ask
    assert!(refused(|answer| answer.refusals[0].tablet = 9));
    // a map of another length, none where one was asked, a refused tablet mapped to a group
    assert!(refused(|answer| answer.map = Some(vec![0, 0])));
    assert!(refused(|answer| answer.map = None));
    assert!(refused(|answer| answer.map = Some(vec![0, 0, 0])));
    // a key reached in a tablet not asked, in a tablet refused, before the page's cursor
    assert!(refused(|answer| answer.reached = Some(tablet_range(9).0)));
    assert!(refused(|answer| answer.reached = Some(tablet_range(4095).0)));
    assert!(refused(|answer| answer.reached = Some(tablet_range(4).0 + 6)));
    // a map nobody asked for
    let mut quiet = page();
    quiet.groups = false;
    assert!(answer().check_against(&quiet, max_body).is_err());
}

/// How far a page got is one key: the tablets below it are finished, and its own is when the
/// key is its last and the page stopped inside no partition
#[test]
fn an_answers_progress_is_one_key() {
    let asked = page();
    // stopped inside tablet 4, inside a partition: 3 is finished, 4 keeps a cursor with its position
    let part = answer();
    assert_eq!(part.finished(&asked).iter().collect::<Vec<_>>(), vec![3]);
    assert_eq!(
        part.cursor(),
        Some(ScanCursor {
            key: tablet_range(4).0 + 77,
            position: vec![0xbb; 5],
        })
    );
    // reached tablet 4's last key, inside no partition: 3 and 4 are finished, no cursor is left
    let mut whole = answer();
    whole.reached = Some(tablet_range(4).1);
    whole.position.clear();
    assert_eq!(whole.finished(&asked).iter().collect::<Vec<_>>(), vec![3, 4]);
    assert_eq!(whole.cursor(), None);
    // at its last key but inside that key's partition: not finished
    let mut inside = answer();
    inside.reached = Some(tablet_range(4).1);
    assert_eq!(inside.finished(&asked).iter().collect::<Vec<_>>(), vec![3]);
    assert!(inside.cursor().is_some());
    // a refused tablet below the key is never finished
    let mut refused = answer();
    refused.refusals.insert(
        0,
        ScanRefusal {
            tablet: 3,
            code: ErrorCode::Quarantined,
        },
    );
    assert_eq!(refused.finished(&asked).iter().collect::<Vec<_>>(), Vec::<u16>::new());
    // an answer that covered nothing finished nothing
    let nothing = ScanAnswer::empty(v7(1), ScanBody::Partitions, ScanEnded::Deadline);
    assert!(nothing.finished(&asked).is_empty());
    assert_eq!(nothing.cursor(), None);
}

/// A token whose check fails, or that another build, cluster, table or scan wrote, is refused
/// by name before any page is sent
#[test]
fn a_resume_token_that_does_not_check_is_refused_by_name() {
    let kept = token().encode();
    // any byte flipped anywhere fails the check, but the version's, which is named first
    for at in 0..kept.len() {
        let mut damaged = kept.clone();
        damaged[at] ^= 0x10;
        match ScanToken::decode(&damaged) {
            Err(TokenError::UnknownVersion(_)) => assert_eq!(at, 4),
            Err(TokenError::Damaged(_)) => assert_ne!(at, 4),
            other => panic!("byte {at} flipped read as {other:?}"),
        }
    }
    // cut short anywhere, or longer by a byte
    for len in 0..kept.len() {
        assert!(matches!(
            ScanToken::decode(&kept[..len]),
            Err(TokenError::Damaged(_))
        ));
    }
    let mut longer = kept.clone();
    longer.push(0);
    assert!(matches!(ScanToken::decode(&longer), Err(TokenError::Damaged(_))));
    // a token whose check holds over counts its bytes cannot hold
    let mut claims = kept[..kept.len() - 8].to_vec();
    claims[10..12].copy_from_slice(&4000u16.to_le_bytes());
    let check = crate::shared::checksum::crc64(&claims);
    claims.extend_from_slice(&check.to_le_bytes());
    assert!(matches!(ScanToken::decode(&claims), Err(TokenError::Damaged(_))));
    // the scan it was taken from, and nothing else, is resumed
    let read = ScanToken::decode(&kept).unwrap();
    assert_eq!(read.resumes(&identity()), Ok(()));
    let other = |change: fn(&mut ScanIdentity)| {
        let mut scan = identity();
        change(&mut scan);
        read.resumes(&scan)
    };
    assert_eq!(other(|scan| scan.cluster = v7(3)), Err(TokenError::WrongCluster));
    assert_eq!(other(|scan| scan.target += 1), Err(TokenError::WrongFingerprint));
    assert_eq!(other(|scan| scan.fingerprint += 1), Err(TokenError::WrongFingerprint));
    assert_eq!(other(|scan| scan.spec_digest += 1), Err(TokenError::WrongSpec));
    assert_eq!(other(|scan| scan.level = None), Err(TokenError::WrongSpec));
    assert_eq!(other(|scan| scan.body = ScanBody::Rows), Err(TokenError::WrongSpec));
    // an aggregate's terms are its digest's, a scan of none its spec's alone as before aggregates
    let terms = aggregate_page().terms;
    let spec = page().spec;
    assert_eq!(ScanIdentity::spec_digest_of(&spec, &[]), crate::shared::checksum::crc64(&spec));
    assert_ne!(ScanIdentity::spec_digest_of(&spec, &terms), ScanIdentity::spec_digest_of(&spec, &[]));
    assert_ne!(
        ScanIdentity::spec_digest_of(&spec, &terms),
        ScanIdentity::spec_digest_of(&spec, &terms[..2])
    );
    // each refusal says what it is
    assert!(TokenError::WrongSpec.to_string().contains("filter"));
    assert!(TokenError::UnknownVersion(2).to_string().contains("version 2"));
}

/// No byte of a page, an answer or a token, flipped or cut, panics the build that reads it
#[test]
fn every_byte_of_a_scan_frame_flipped_never_panics() {
    // a page and an answer in partitions, and an aggregate's
    for (asked, answered) in [(page(), answer()), (aggregate_page(), aggregate_answer())] {
        let asked = asked.encode(MAX_FRAME).unwrap();
        let answered = answered.encode(MAX_FRAME).unwrap();
        for bit in 0..8 {
            for at in HEADER_LEN..asked.len() {
                let mut frame = asked.clone();
                frame[at] ^= 1 << bit;
                if let Ok(read) = read_page(&frame) {
                    // what still reads is something this build could have written
                    let _ = read.refusal();
                    assert_eq!(read_page(&read.encode(MAX_FRAME).unwrap()).unwrap(), read);
                }
            }
            for at in HEADER_LEN + 16..answered.len() {
                let mut frame = answered.clone();
                frame[at] ^= 1 << bit;
                if let Ok(read) = read_answer(&frame) {
                    let _ = read.check_against(&page(), u64::MAX);
                    let _ = read.check_against(&aggregate_page(), u64::MAX);
                    let _ = read.finished(&page());
                    let _ = read.cursor();
                }
            }
        }
        // every length a frame could be cut to
        for len in HEADER_LEN..asked.len() {
            let mut frame = asked[..len].to_vec();
            frame[4..8].copy_from_slice(&((len - HEADER_LEN) as u32).to_le_bytes());
            assert!(read_page(&frame).is_err());
        }
        for len in HEADER_LEN + 16..answered.len() {
            let mut frame = answered[..len].to_vec();
            frame[4..8].copy_from_slice(&((len - HEADER_LEN) as u32).to_le_bytes());
            assert!(read_answer(&frame).is_err());
        }
    }
}

/// An aggregate's page carries its terms between the positions and the spec, and its answer its values
/// between the map and the position, its count the head's rows and no body
/// ([F156](../../../../../docs/src/features/shard-aggregates.md))
#[test]
fn an_aggregates_page_and_answer_are_pinned_by_their_bytes() {
    let asked = aggregate_page();
    let frame = asked.encode(MAX_FRAME).unwrap();
    let head = &frame[HEADER_LEN..];
    assert_eq!(head[58], 2, "the body: an aggregate");
    assert_eq!(&head[48..56], &[0u8; 8], "no layout");
    assert_eq!(&head[66..68], &3u16.to_le_bytes(), "the terms");
    assert_eq!(&head[68..76], &[0u8; 8], "no rows nor answer bytes");
    // the terms after the positions, an op, a reserved byte and a field's position each, padded to sixteen
    assert_eq!(&head[704..708], &[1, 0, 2, 0]);
    assert_eq!(&head[708..712], &[2, 0, 2, 0]);
    assert_eq!(&head[712..716], &[3, 0, 9, 0]);
    assert_eq!(&head[716..720], &[0u8; 4]);
    // and the spec after them, still filling the frame
    assert_eq!(&head[720..768], &[0xcd; 48]);
    assert_eq!(head.len(), 768);
    assert_eq!(read_page(&frame).unwrap(), asked);
    // an aggregate has no body to hold an answer to
    assert_eq!(asked.body_bound(), 0);
    assert_eq!(asked.refusal(), None);

    let answered = aggregate_answer();
    let frame = answered.encode(MAX_FRAME).unwrap();
    let header = Header::decode(frame[..HEADER_LEN].try_into().unwrap(), MAX_FRAME).unwrap();
    assert!(!header.flags.contains(Flags::STREAMED), "no body, no stream");
    let head = &frame[HEADER_LEN + 16..];
    assert_eq!(head[1], 2, "the body: an aggregate");
    assert_eq!(&head[12..16], &[0u8; 4], "no chunks");
    assert_eq!(&head[32..40], &[0u8; 8], "no body");
    assert_eq!(&head[44..48], &40u32.to_le_bytes(), "the count: the rows the page kept");
    assert_eq!(&head[76..78], &3u16.to_le_bytes(), "the values");
    assert_eq!(&head[78..80], &[0, 0]);
    // the groups, the refusals and the map as before, then a value of 32 bytes a term, then the position
    let values = &head[108..204];
    assert_eq!(&values[0..16], &(-1_000_000i128).to_le_bytes());
    assert_eq!(&values[16..24], &38u64.to_le_bytes());
    assert_eq!(values[24], 1, "a value");
    assert_eq!(&values[25..32], &[0u8; 7]);
    assert_eq!(&values[64..72], &2.5f64.to_bits().to_le_bytes());
    assert_eq!(&values[72..80], &[0u8; 8]);
    assert_eq!(values[88], 0b11, "a float's value");
    assert_eq!(&head[204..209], &[0xbb; 5]);
    assert_eq!(head.len(), 209);
    let read = read_answer(&frame).unwrap();
    assert_eq!(read, answered);
    assert_eq!(read.check_against(&asked, asked.body_bound()), Ok(()));
}

/// An aggregate's page or answer that cannot be right is malformed, and one this build does not serve is
/// refused by name
#[test]
fn an_aggregates_frame_that_cannot_be_right_is_refused() {
    /// Whether an aggregate's page's frame, changed, is refused as malformed
    fn malformed_page(change: impl FnOnce(&mut Vec<u8>)) -> bool {
        let mut frame = aggregate_page().encode(MAX_FRAME).unwrap();
        change(&mut frame);
        let len = (frame.len() - HEADER_LEN) as u32;
        frame[4..8].copy_from_slice(&len.to_le_bytes());
        matches!(
            read_page(&frame),
            Err(ProtocolError::MalformedScan(_) | ProtocolError::BodyTooShort { .. })
        )
    }
    /// Whether an aggregate's answer's frame, changed, is refused as malformed
    fn malformed_answer(change: impl FnOnce(&mut Vec<u8>)) -> bool {
        let mut frame = aggregate_answer().encode(MAX_FRAME).unwrap();
        change(&mut frame);
        let len = (frame.len() - HEADER_LEN) as u32;
        frame[4..8].copy_from_slice(&len.to_le_bytes());
        matches!(
            read_answer(&frame),
            Err(ProtocolError::MalformedScan(_) | ProtocolError::BodyTooShort { .. })
        )
    }
    let head = HEADER_LEN;
    assert!(!malformed_page(|_| {}));
    // more terms than a page carries, counted before anything is sized by them
    assert!(malformed_page(|frame| frame[head + 66..head + 68].copy_from_slice(&17u16.to_le_bytes())));
    // a count that claims a term more than the frame holds, and one fewer
    assert!(malformed_page(|frame| frame[head + 66] = 5));
    assert!(malformed_page(|frame| frame[head + 66] = 2));
    // an op nothing reads, a term's reserved byte, padding that is not zeros
    assert!(malformed_page(|frame| frame[head + 704] = 4));
    assert!(malformed_page(|frame| frame[head + 705] = 1));
    assert!(malformed_page(|frame| frame[head + 719] = 1));
    // terms on a page in rows
    assert!(malformed_page(|frame| frame[head + 58] = 0));
    // a client of this build writes none of them
    let mut asked = aggregate_page();
    asked.body = ScanBody::Rows;
    assert!(asked.encode(MAX_FRAME).is_err(), "terms on rows");
    let mut asked = aggregate_page();
    asked.terms = vec![asked.terms[0]; 17];
    assert!(asked.encode(MAX_FRAME).is_err(), "seventeen terms");
    // well formed, and refused by name: a bound it never hands out, a term asked twice
    for change in [
        |page: &mut ScanPage| page.rows = 10,
        |page: &mut ScanPage| page.answer_bytes = 10,
        |page: &mut ScanPage| page.terms.push(page.terms[0]),
    ] {
        let mut asked = aggregate_page();
        change(&mut asked);
        let read = read_page(&asked.encode(MAX_FRAME).unwrap()).unwrap();
        assert_eq!(read.refusal().map(|(code, _)| code), Some(ErrorCode::InvalidRequest));
    }
    // a count alone asks no term, and is served
    let mut count = aggregate_page();
    count.terms.clear();
    assert_eq!(read_page(&count.encode(MAX_FRAME).unwrap()).unwrap(), count);
    assert_eq!(count.refusal(), None);

    let head = HEADER_LEN + 16;
    assert!(!malformed_answer(|_| {}));
    // more values than a page carries terms, a count that claims one more or one fewer
    assert!(malformed_answer(|frame| frame[head + 76..head + 78].copy_from_slice(&17u16.to_le_bytes())));
    assert!(malformed_answer(|frame| frame[head + 76] = 4));
    assert!(malformed_answer(|frame| frame[head + 76] = 2));
    // a reserved byte, and a value's flag, its reserved bytes and a float's high bytes
    assert!(malformed_answer(|frame| frame[head + 78] = 1));
    assert!(malformed_answer(|frame| frame[head + 108 + 24] |= 4));
    assert!(malformed_answer(|frame| frame[head + 108 + 31] = 1));
    assert!(malformed_answer(|frame| frame[head + 108 + 64 + 12] = 1));
    // a body on an aggregate's answer, with its stream opened or not
    assert!(malformed_answer(|frame| frame[head + 32..head + 40].copy_from_slice(&64u64.to_le_bytes())));
    // values on an answer in rows
    assert!(malformed_answer(|frame| frame[head + 1] = 0));
    // a server of this build writes none of them
    let mut answered = aggregate_answer();
    answered.body_len = 64;
    answered.chunks = 1;
    assert!(answered.encode(MAX_FRAME).is_err(), "a body");
    let mut answered = aggregate_answer();
    answered.body = ScanBody::Rows;
    assert!(answered.encode(MAX_FRAME).is_err(), "values in rows");
    let mut answered = aggregate_answer();
    answered.reached = None;
    answered.rows_out = 0;
    assert!(answered.encode(MAX_FRAME).is_err(), "values of nothing covered");
    // an answer of nothing covered holds every term empty
    let mut nothing = ScanAnswer::empty(v7(1), ScanBody::Aggregate, ScanEnded::Deadline);
    nothing.values = vec![TermValue::default(); 3];
    assert_eq!(read_answer(&nothing.encode(MAX_FRAME).unwrap()).unwrap(), nothing);
    // and checked against its page: a value a term, no more and no fewer
    let asked = aggregate_page();
    let mut fewer = aggregate_answer();
    fewer.values.pop();
    assert!(fewer.check_against(&asked, 0).is_err());
    assert!(answer().check_against(&asked, u64::MAX).is_err(), "rows for an aggregate");
}

/// A set of tablets is the bitmap a frame carries, read in ascending order
#[test]
fn a_tablet_set_is_its_bitmap() {
    let mut set = TabletSet::new();
    assert!(set.is_empty() && set.first().is_none());
    for tablet in [4095u16, 0, 64, 63, 1000] {
        set.insert(tablet);
    }
    assert_eq!(set.iter().collect::<Vec<_>>(), vec![0, 63, 64, 1000, 4095]);
    assert_eq!(set.len(), 5);
    assert_eq!(set.first(), Some(0));
    assert!(set.contains(64) && !set.contains(65) && !set.contains(u16::MAX));
    assert_eq!(set.rank(0), 0);
    assert_eq!(set.rank(64), 2);
    assert_eq!(set.rank(4095), 4);
    set.remove(64);
    assert!(!set.contains(64));
    let mut bytes = Vec::new();
    set.write(&mut bytes);
    assert_eq!(bytes.len(), 512);
    assert_eq!(TabletSet::read(&bytes), set);
    assert_eq!(TabletSet::all().len(), TABLET_COUNT);
    assert_eq!(TabletSet::all().iter().last(), Some(4095));
}

/// A page's frame is its head and then its spec, the spec never copied into the head's buffer: the head and the
/// scan's own spec written one after the other are the bytes `encode` writes, for a spec of a few bytes, of none
/// and of the most a page carries, and the head ends at a multiple of sixteen past the header
/// ([O176](../../../../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
#[test]
fn a_pages_spec_is_its_frames_last_part() {
    for spec_len in [48, 0, SCAN_MAX_SPEC_BYTES] {
        let mut asked = page();
        asked.spec = vec![0xcd; spec_len].into();
        // the two parts a client writes, the second the page's own buffer
        let head = asked.encode_head(MAX_FRAME).unwrap();
        let mut parts = head.clone();
        parts.extend_from_slice(&asked.spec);
        assert_eq!(parts, asked.encode(MAX_FRAME).unwrap(), "a spec of {spec_len} bytes");
        assert_eq!((head.len() - HEADER_LEN) % 16, 0, "the spec starts at a multiple of sixteen");
        // and the header counts the spec the head's buffer does not hold
        let header = Header::decode(head[..HEADER_LEN].try_into().expect("a header"), MAX_FRAME).unwrap();
        assert_eq!(header.body_len(), head.len() - HEADER_LEN + spec_len);
        assert_eq!(read_page(&parts).unwrap(), asked);
    }
}

/// A node takes a page's spec as a slice of the frame's body it read and holds, never a copy, and reads every
/// other section as a copy of the frame would
/// ([O176](../../../../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
#[test]
fn a_frames_spec_is_a_slice_of_its_body() {
    let asked = page();
    let frame = asked.encode(MAX_FRAME).unwrap();
    let header = Header::decode(frame[..HEADER_LEN].try_into().expect("a header"), MAX_FRAME).unwrap();
    let body = bytes::Bytes::copy_from_slice(&frame[HEADER_LEN..]);
    let read = ScanPage::decode_shared(&header, body.clone()).unwrap();
    assert_eq!(read, asked);
    // the spec lies in the body itself, its last bytes
    let spec_at = body.len() - asked.spec.len();
    assert_eq!(read.spec.as_ptr(), body[spec_at..].as_ptr(), "the spec was copied out of its frame");
    // and a page read from a borrowed body is the same page
    assert_eq!(ScanPage::decode(&header, &body).unwrap(), read);
}

/// The aggregate's page asked by group: by the field at 3, one term, and a column of each kind, its ask ahead
/// of its spec
fn grouped_page() -> ScanPage {
    let ask = GroupAsk {
        by: Some(3),
        columns: vec![
            GroupColumn { op: GroupOp::Counted, field: 5 },
            GroupColumn { op: GroupOp::Distinct, field: 6 },
            GroupColumn { op: GroupOp::Approx, field: 7 },
        ],
    };
    let mut asked = aggregate_page();
    asked.answer_bytes = SCAN_DEFAULT_ANSWER_BYTES;
    asked.terms.truncate(1);
    asked.spec = [ask.encode().as_slice(), &asked.spec].concat().into();
    asked
}

/// A grouped page is an aggregate's that bounds its answer's bytes, its ask pinned at the front of its spec, and
/// its answer alone among an aggregate's has a body ([F191](../../../../../docs/src/features/grouped-aggregates.md))
///
/// A build before wire 33 refuses a page with these bytes by name, "an aggregate's page bounds rows or answer
/// bytes it never hands out", before it reads its spec: what stands in for the capability bit there is none left
/// of. So neither the bound nor where it lies may move.
#[test]
fn a_grouped_page_and_answer_are_pinned_by_their_bytes() {
    let asked = grouped_page();
    let frame = asked.encode(MAX_FRAME).unwrap();
    let head = &frame[HEADER_LEN..];
    assert_eq!(head[58], 2, "the body: an aggregate");
    assert_eq!(&head[66..68], &1u16.to_le_bytes(), "the terms");
    assert_eq!(&head[68..72], &[0u8; 4], "no rows");
    assert_eq!(&head[72..76], &(1024u32 * 1024).to_le_bytes(), "the answer's bytes, which name it grouped");
    // the term padded to sixteen, then the ask, then the spec where it still lies on a sixteenth byte
    let ask = &head[720..720 + GROUP_ASK_BYTES];
    assert_eq!(&ask[..28], &[1, 1, 3, 0, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 5, 0, 2, 0, 6, 0, 3, 0, 7, 0]);
    assert!(ask[28..].iter().all(|byte| *byte == 0));
    assert_eq!(&head[720 + GROUP_ASK_BYTES..], &[0xcd; 48]);
    let read = read_page(&frame).unwrap();
    assert_eq!(read, asked);
    assert_eq!(read.refusal(), None);
    assert_eq!(read.group_ask().unwrap().unwrap().by, Some(3));
    assert!(asked.body_bound() > 0);

    // its answer: groups in a body, and no value in its frame
    let mut answered = aggregate_answer();
    answered.values.clear();
    (answered.chunks, answered.body_len) = (1, 96);
    let frame = answered.encode(MAX_FRAME).unwrap();
    let header = Header::decode(frame[..HEADER_LEN].try_into().unwrap(), MAX_FRAME).unwrap();
    assert!(header.flags.contains(Flags::STREAMED), "a body streams");
    assert_eq!(read_answer(&frame).unwrap(), answered);
    assert_eq!(answered.check_against(&asked, asked.body_bound()), Ok(()));
    // a page that asked no groups takes none, and one that did takes no values
    let mut plain = aggregate_page();
    plain.terms.clear();
    assert!(answered.check_against(&plain, u64::MAX).is_err());
    assert!(aggregate_answer().check_against(&asked, asked.body_bound()).is_err());
}

/// A grouped page whose ask cannot be read is refused by name, and never ends its connection
#[test]
fn a_grouped_page_that_cannot_be_read_is_refused_by_name() {
    for change in [
        |page: &mut ScanPage| page.spec = page.spec.slice(..GROUP_ASK_BYTES - 1),
        |page: &mut ScanPage| page.spec = page.spec.slice(16..),
        |page: &mut ScanPage| page.rows = 10,
        |page: &mut ScanPage| page.answer_bytes = SCAN_MAX_ANSWER_BYTES + 1,
    ] {
        let mut asked = grouped_page();
        change(&mut asked);
        let read = read_page(&asked.encode(MAX_FRAME).unwrap()).unwrap();
        assert_eq!(read.refusal().map(|(code, _)| code), Some(ErrorCode::InvalidRequest));
    }
}
