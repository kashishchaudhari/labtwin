// Standard-format writers for raw instrument data and campaign records.
// Artifact text never contains wall-clock time, so the same run always produces
// byte-identical files (and therefore the same hash) on replay.

import { IR_AXIS, GC } from '../twin/instruments.js';
import { STOCKS, REACTOR } from '../twin/chemistry.js';

const f = (v, d = 6) => Number(v).toFixed(d);

// JCAMP-DX 4.24 infrared spectrum, uncompressed (X,Y) pairs
export function irToJcamp(spectrum, { runId, cond }) {
  const lines = [
    `##TITLE=LabTwin inline FTIR, run ${runId}`,
    '##JCAMP-DX=4.24',
    '##DATA TYPE=INFRARED SPECTRUM',
    '##ORIGIN=LabTwin simulated ATR flow cell',
    '##OWNER=public',
    `##SAMPLE DESCRIPTION=AcOH + EtOH esterification, T=${cond.T} C, tau=${cond.tau} min, EtOH:AcOH=${cond.ratio}, HCl=${cond.cat} mol%`,
    '##XUNITS=1/CM',
    '##YUNITS=ABSORBANCE',
    `##FIRSTX=${IR_AXIS[0]}`,
    `##LASTX=${IR_AXIS[IR_AXIS.length - 1]}`,
    `##NPOINTS=${IR_AXIS.length}`,
    `##$LABTWIN RUN ID=${runId}`,
    '##XYPOINTS=(XY..XY)',
    ...IR_AXIS.map((x, i) => `${x}, ${f(spectrum[i])}`),
    '##END=',
  ];
  return lines.join('\n') + '\n';
}

export function gcTraceToCsv(trace) {
  return 'time_min,fid_signal\n' + GC.axis.map((t, i) => `${f(t, 2)},${f(trace[i], 4)}`).join('\n') + '\n';
}

export function gcPeakTable(areas) {
  const peaks = Object.entries(GC.peaks).map(([id, p]) => ({
    id,
    compound: p.label,
    retention_time_min: p.rt,
    area: Number(f(areas[id], 4)),
  }));
  return JSON.stringify({ method: 'GC-FID, internal standard chlorobenzene 0.050 M, 1:21 dilution', peaks }, null, 2) + '\n';
}

// Campaign record loosely following the Open Reaction Database layout
// (inputs / conditions / outcomes / provenance). Not a validated ORD protobuf.
export function campaignToOrdStyle({ campaign, rows }) {
  return {
    schema: 'labtwin/ord-style/v1',
    note: 'Layout follows Open Reaction Database concepts (inputs, conditions, outcomes, provenance); not schema-validated ORD.',
    campaign,
    reactions: rows.map((r) => ({
      reaction_id: r.run_id,
      identifiers: [{ type: 'NAME', value: 'Fischer esterification of acetic acid with ethanol (HCl catalyst)' }],
      inputs: {
        stream_A: { component: STOCKS.A.label, concentration_M: STOCKS.A.AcOH, flow_mL_min: r.q_a_ml_min },
        stream_B: { component: STOCKS.B.label, concentration_M: STOCKS.B.EtOH, flow_mL_min: r.q_b_ml_min },
        stream_C: { component: STOCKS.C.label, hcl_concentration_M: STOCKS.C.HCl, flow_mL_min: r.q_c_ml_min },
      },
      conditions: {
        temperature_setpoint_C: r.t_set_c,
        reactor: { type: 'PFA coil (plug flow)', volume_mL: REACTOR.volume_mL },
        pressure_control: { type: 'back-pressure regulator', setpoint_psi: REACTOR.bpr_psi },
        flow: true,
        ...JSON.parse(r.conditions_json),
      },
      outcomes:
        r.status === 'accepted'
          ? [{
              analyses: {
                gc_fid: { conversion: r.conv_gc, etcl_per_etoac: r.etcl_ratio },
                inline_ftir: { conversion: r.conv_ir },
              },
              products: [{ compound: 'ethyl acetate', production_mmol_h: r.etoac_mmol_h }],
            }]
          : [],
      provenance: {
        status: r.status,
        attempt: r.attempt,
        decision: { seq: r.decision_seq, optimizer: r.optimizer, reason: r.reason, predicted_conversion: r.predicted_conv },
        calibration_id: r.calibration_id,
        raw_data_sha256: r.derived_from_json ? JSON.parse(r.derived_from_json) : [],
        injected_fault: r.injected_fault,
      },
    })),
  };
}
