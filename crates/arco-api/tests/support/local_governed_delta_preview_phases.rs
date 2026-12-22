use std::ops::Range;

use arco_core::storage::qualification_range::Phase;
use serde_json::{Value, json};

pub(super) struct ProviderSpan {
    pub(super) logical_request_id: u64,
    pub(super) retry_index: usize,
    pub(super) status: u16,
    pub(super) start_ns: u64,
    pub(super) headers_ns: u64,
}

const ORDER: [Phase; 6] = [
    Phase::RangeBegin,
    Phase::BodyBegin,
    Phase::BodyEnd,
    Phase::EncodeBegin,
    Phase::EncodeEnd,
    Phase::FinalAuthorizationEnd,
];

#[derive(Default)]
pub(super) struct RangePhases {
    ticks: [u64; ORDER.len()],
    next: usize,
    provider: Option<ProviderSpan>,
    invalid: bool,
}

impl RangePhases {
    pub(super) fn mark(&mut self, phase: Phase, tick: u64) {
        let previous = self.next.checked_sub(1).and_then(|i| self.ticks.get(i));
        if ORDER.get(self.next) != Some(&phase) || previous.is_some_and(|&previous| previous > tick)
        {
            self.invalid = true;
        } else if let Some(slot) = self.ticks.get_mut(self.next) {
            *slot = tick;
            self.next += 1;
        }
    }

    pub(super) fn provider(&mut self, span: ProviderSpan) {
        let [range_begin, ..] = self.ticks;
        if self.next != 1
            || span.start_ns < range_begin
            || span.headers_ns < span.start_ns
            || self
                .provider
                .as_ref()
                .map_or(span.retry_index != 0, |previous| {
                    previous.logical_request_id != span.logical_request_id
                        || previous.retry_index.checked_add(1) != Some(span.retry_index)
                        || (200..300).contains(&previous.status)
                        || previous.headers_ns > span.start_ns
                })
        {
            self.invalid = true;
        }
        self.provider = Some(span);
    }

    pub(super) fn row(&self, owner_id: &str, attempts: usize, owner: Range<u64>) -> Option<Value> {
        let provider = self.provider.as_ref()?;
        let [
            range_begin,
            body_begin,
            body_end,
            encode_begin,
            encode_end,
            final_authorization_end,
        ] = self.ticks;
        if self.invalid
            || self.next != ORDER.len()
            || provider.status != 206
            || provider.retry_index.checked_add(1) != Some(attempts)
            || owner.start > range_begin
            || provider.headers_ns > body_begin
            || final_authorization_end > owner.end
        {
            return None;
        }
        Some(json!({
            "schema_version":1, "event":"range_phases", "clock":"host-monotonic",
            "owner_request_id":owner_id,
            "logical_request_id":provider.logical_request_id, "retry_index":provider.retry_index,
            "range_begin_ns":range_begin, "body_begin_ns":body_begin, "body_end_ns":body_end,
            "encode_begin_ns":encode_begin, "encode_end_ns":encode_end,
            "final_authorization_end_ns":final_authorization_end
        }))
    }
}

#[test]
fn range_phase_record_requires_order_and_one_observed_conditional_get() {
    let provider = |logical_request_id, retry_index, status, start_ns, headers_ns| ProviderSpan {
        logical_request_id,
        retry_index,
        status,
        start_ns,
        headers_ns,
    };
    let complete = |marks: &[(Phase, u64)], retry_id, headers_ns| {
        let mut phases = RangePhases::default();
        phases.mark(Phase::RangeBegin, 2);
        phases.provider(provider(8, 0, 503, 3, 4));
        phases.provider(provider(retry_id, 1, 206, 5, headers_ns));
        for &(phase, tick) in marks {
            phases.mark(phase, tick);
        }
        phases
    };
    let marks = [
        (Phase::BodyBegin, 7),
        (Phase::BodyEnd, 8),
        (Phase::EncodeBegin, 8),
        (Phase::EncodeEnd, 9),
        (Phase::FinalAuthorizationEnd, 10),
    ];
    let valid = complete(&marks, 8, 6);
    assert_eq!(
        valid.row("echoed-id", 2, 1..11),
        Some(json!({
            "schema_version":1, "event":"range_phases", "clock":"host-monotonic",
            "owner_request_id":"echoed-id", "logical_request_id":8, "retry_index":1,
            "range_begin_ns":2, "body_begin_ns":7, "body_end_ns":8,
            "encode_begin_ns":8, "encode_end_ns":9, "final_authorization_end_ns":10
        }))
    );
    assert!(valid.row("echoed-id", 3, 1..11).is_none()); // foreign attempt
    assert!(valid.row("echoed-id", 2, 1..9).is_none());
    assert!(complete(&marks, 9, 6).row("echoed-id", 2, 1..11).is_none()); // foreign logical GET
    assert!(complete(&marks, 8, 8).row("echoed-id", 2, 1..11).is_none()); // late headers
    for (phase, _) in marks {
        let mut missing = marks.to_vec();
        missing.retain(|&(mark, _)| mark != phase);
        assert!(
            complete(&missing, 8, 6)
                .row("echoed-id", 2, 1..11)
                .is_none()
        );
    }
    let mut duplicate = marks.to_vec();
    duplicate.push((Phase::FinalAuthorizationEnd, 10));
    let mut misordered = marks;
    misordered.swap(0, 1);
    for invalid in [duplicate.as_slice(), &misordered] {
        assert!(complete(invalid, 8, 6).row("echoed-id", 2, 1..11).is_none());
    }
    let mut backwards = marks;
    if let [_, body_end, ..] = &mut backwards[..] {
        body_end.1 = 6;
    }
    assert!(
        complete(&backwards, 8, 6)
            .row("echoed-id", 2, 1..11)
            .is_none()
    );
}
