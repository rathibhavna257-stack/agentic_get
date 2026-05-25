import { useState, useEffect, useCallback } from 'react';
import { Activity, Cpu, Zap, Clock, AlertTriangle, CheckCircle, RefreshCw, Eye, TrendingUp, Database, Radio, Layers } from 'lucide-react';
import { streamingApi, pipelineApi } from '../lib/api';
import { StreamingStatus, StreamingEvent, AgentStatus, AIFinding } from '../lib/types';
import { ConsumerLagChart, ThroughputChart } from '../components/charts';
import { GlassCard, AgentCard, LoadingSpinner, ConfidenceBadge } from '../components/ui';
import { formatDateTime, agentLabel } from '../lib/utils';

const ACTIVE_RUN_KEY = 'ct_active_run_id';

function fmtChartTime(iso: string): string {
  if (!iso) return '—';
  try {
    return new Date(iso).toLocaleTimeString();
  } catch {
    return iso;
  }
}

function normalizeStatus(raw: Record<string, unknown>): StreamingStatus {
  const producer = raw.producer as StreamingStatus['producer'];
  const consumer = raw.consumer as StreamingStatus['consumer'];
  const topic = raw.topic as StreamingStatus['topic'];
  const progress = raw.progress as { events_processed?: number } | undefined;
  const pipelineStatus = String(raw.pipeline_status ?? 'unknown');
  const uptimeSec = raw.uptime_seconds as number | undefined;

  return {
    run_id: String(raw.run_id ?? ''),
    pipeline_status: pipelineStatus,
    events_processed: Number(raw.events_processed ?? progress?.events_processed ?? 0),
    events_per_sec_avg: Number(raw.events_per_sec_avg ?? 0),
    kafka_connected:
      pipelineStatus === 'running' ||
      producer?.status === 'RUNNING' ||
      consumer?.status === 'RUNNING',
    throughput_per_sec: Number(raw.events_per_sec_avg ?? 0),
    consumer_lag: Number(consumer?.consumer_lag_avg ?? 0),
    records_processed: Number(raw.events_processed ?? progress?.events_processed ?? 0),
    partitions: topic?.partitions,
    uptime: uptimeSec != null ? `${Math.floor(uptimeSec)}s` : undefined,
    anomalies_detected: 0,
    producer,
    consumer,
    topic,
  };
}

export default function Streaming() {
  const [status, setStatus] = useState<StreamingStatus | null>(null);
  const [lagHistory, setLagHistory] = useState<{ time: string; lag: number }[]>([]);
  const [throughputHistory, setThroughputHistory] = useState<{ time: string; in: number; out: number }[]>([]);
  const [events, setEvents] = useState<StreamingEvent[]>([]);
  const [agents, setAgents] = useState<AgentStatus[]>([]);
  const [findings, setFindings] = useState<AIFinding[]>([]);
  const [windowStatus, setWindowStatus] = useState<{
    current_window: number;
    window_size: number;
    events_in_window: number;
    rolling_metrics_status: string;
    window_start?: string;
    window_end?: string;
  } | null>(null);
  const [loading, setLoading] = useState(true);
  const [lastRefresh, setLastRefresh] = useState<Date>(new Date());
  const [activeTab, setActiveTab] = useState<'events' | 'findings'>('events');
  const [filterSeverity, setFilterSeverity] = useState<string>('all');
  const [runId, setRunId] = useState<string | null>(null);

  const fetchAll = useCallback(async () => {
    if (!runId) return;
    try {
      const [s, lagRes, tpRes, evRes, agRes, fiRes, ws] = await Promise.all([
        streamingApi.getStatus(runId),
        streamingApi.getLagHistory(runId),
        streamingApi.getThroughputHistory(runId),
        streamingApi.getRecentEvents(runId, 30),
        streamingApi.getAgentsStatus(runId),
        streamingApi.getAIFindings(runId, 30),
        streamingApi.getWindowStatus(runId),
      ]);

      setStatus(normalizeStatus(s as Record<string, unknown>));

      const lagPts = Array.isArray((lagRes as { data_points?: unknown }).data_points)
        ? (lagRes as { data_points: { timestamp: string; consumer_lag: number }[] }).data_points
        : [];
      setLagHistory(
        lagPts.map((p) => ({
          time: fmtChartTime(p.timestamp),
          lag: p.consumer_lag,
        })),
      );

      const tpPts = Array.isArray((tpRes as { data_points?: unknown }).data_points)
        ? (tpRes as { data_points: { timestamp: string; events_per_sec: number }[] }).data_points
        : [];
      setThroughputHistory(
        tpPts.map((p) => ({
          time: fmtChartTime(p.timestamp),
          in: p.events_per_sec,
          out: Math.round(p.events_per_sec * 0.85 * 10) / 10,
        })),
      );

      const evList = Array.isArray((evRes as { events?: unknown }).events)
        ? (evRes as { events: { event_id: string; event_type: string; time: string; status: string }[] }).events
        : [];
      setEvents(
        evList.map((e) => ({
          event_type: e.event_type,
          message: `${e.event_type} · ${e.status}`,
          severity: e.status === 'published' ? 'low' : null,
          timestamp: e.time,
          record_id: e.event_id,
        })),
      );

      const agList = Array.isArray((agRes as { agents?: unknown }).agents)
        ? (agRes as { agents: { name: string; status: string; confidence?: number; last_run?: string }[] }).agents
        : [];
      setAgents(
        agList.map((a) => ({
          agent_id: a.name,
          name: a.name.replace(/_/g, ' ').replace(/\b\w/g, (c) => c.toUpperCase()),
          status: a.status,
          last_run: a.last_run || '—',
          confidence: a.confidence ?? 0,
          inferences: 0,
          findings_count: 0,
          avg_latency_ms: 0,
        })),
      );

      const fiList = Array.isArray((fiRes as { findings?: unknown }).findings)
        ? (fiRes as { findings: { id: string; severity: string; message: string; agent: string; timestamp: string }[] }).findings
        : [];
      setFindings(
        fiList.map((f) => ({
          finding_type: f.id || 'Finding',
          severity: f.severity,
          confidence: 0,
          description: f.message,
          agent: f.agent,
          record_ids: [],
        })),
      );

      setWindowStatus(ws as typeof windowStatus);
      setLastRefresh(new Date());
    } catch (e) {
      console.error('Streaming fetch error', e);
    } finally {
      setLoading(false);
    }
  }, [runId]);

  useEffect(() => {
    let cancelled = false;

    const resolveRun = async () => {
      const stored = sessionStorage.getItem(ACTIVE_RUN_KEY);
      try {
        const active = (await pipelineApi.getActiveRun()) as { run_id?: string | null };
        const id = active?.run_id || stored;
        if (!cancelled && id) setRunId(id);
      } catch {
        if (!cancelled && stored) setRunId(stored);
      }
    };

    resolveRun();
    const interval = setInterval(resolveRun, 2000);
    return () => {
      cancelled = true;
      clearInterval(interval);
    };
  }, []);

  useEffect(() => {
    if (!runId) {
      setLoading(false);
      return;
    }
    setLoading(true);
    fetchAll();
    const interval = setInterval(fetchAll, 3000);
    return () => clearInterval(interval);
  }, [fetchAll, runId]);

  const filteredFindings =
    filterSeverity === 'all' ? findings : findings.filter((f) => f.severity === filterSeverity);

  const windowPct =
    windowStatus && windowStatus.window_size > 0
      ? Math.min(100, Math.round((windowStatus.events_in_window / windowStatus.window_size) * 100))
      : 0;

  const severityColor: Record<string, string> = {
    critical: 'text-red-400 bg-red-500/10 border-red-500/30',
    high: 'text-orange-400 bg-orange-500/10 border-orange-500/30',
    medium: 'text-yellow-400 bg-yellow-500/10 border-yellow-500/30',
    low: 'text-blue-400 bg-blue-500/10 border-blue-500/30',
    info: 'text-slate-400 bg-slate-500/10 border-slate-500/30',
  };

  const eventTypeIcon: Record<string, JSX.Element> = {
    anomaly_detected: <AlertTriangle size={13} className="text-red-400" />,
    record_processed: <CheckCircle size={13} className="text-green-400" />,
    patient_record: <CheckCircle size={13} className="text-green-400" />,
    agent_inference: <Cpu size={13} className="text-blue-400" />,
    window_closed: <Clock size={13} className="text-purple-400" />,
    lag_spike: <TrendingUp size={13} className="text-orange-400" />,
  };

  if (!runId) {
    return (
      <div className="flex flex-col items-center justify-center h-full gap-3 p-8 text-center">
        <Radio size={32} className="text-slate-500" />
        <p className="text-slate-300 font-space text-lg">No active pipeline run</p>
        <p className="text-sm text-slate-500 max-w-md">
          Start a run from the <strong>Pipeline</strong> page, then open this page while it is running or in review.
        </p>
      </div>
    );
  }

  if (loading && !status) {
    return (
      <div className="flex items-center justify-center h-full">
        <LoadingSpinner size="lg" />
      </div>
    );
  }

  return (
    <div className="p-6 space-y-6 max-w-[1600px] mx-auto">
      <div className="flex items-center justify-between">
        <div>
          <div className="flex items-center gap-2 mb-1">
            <Radio size={20} className="text-blue-400 animate-pulse" />
            <h1 className="text-2xl font-bold text-white font-space">Live Streaming Monitor</h1>
          </div>
          <p className="text-sm text-slate-400 font-dm">
            Run: <span className="text-slate-200 font-mono text-xs">{runId}</span>
            &nbsp;·&nbsp;Status: <span className="text-slate-300">{status?.pipeline_status ?? '—'}</span>
            &nbsp;·&nbsp;Refreshes every 3s
            &nbsp;·&nbsp;Last: <span className="text-slate-300">{lastRefresh.toLocaleTimeString()}</span>
          </p>
        </div>
        <div className="flex items-center gap-3">
          <div
            className={`flex items-center gap-2 px-3 py-1.5 rounded-full text-xs font-medium border ${
              status?.kafka_connected
                ? 'bg-green-500/10 border-green-500/30 text-green-400'
                : 'bg-red-500/10 border-red-500/30 text-red-400'
            }`}
          >
            <span className={`w-2 h-2 rounded-full ${status?.kafka_connected ? 'bg-green-400 animate-pulse' : 'bg-red-400'}`} />
            Kafka {status?.kafka_connected ? 'Connected' : 'Idle'}
          </div>
          <button
            onClick={fetchAll}
            className="flex items-center gap-1.5 px-3 py-1.5 rounded-lg bg-slate-800 border border-slate-700 text-slate-300 hover:text-white text-xs transition-colors"
          >
            <RefreshCw size={13} />
            Refresh
          </button>
        </div>
      </div>

      <div className="grid grid-cols-2 md:grid-cols-4 lg:grid-cols-6 gap-3">
        {[
          {
            label: 'Records/sec',
            value: status?.throughput_per_sec?.toLocaleString() ?? '—',
            icon: <Zap size={16} className="text-blue-400" />,
            sub: 'avg throughput',
          },
          {
            label: 'Consumer Lag',
            value: status?.consumer_lag?.toLocaleString() ?? '—',
            icon: <TrendingUp size={16} className="text-orange-400" />,
            sub: 'messages behind',
          },
          {
            label: 'Processed',
            value: status?.records_processed?.toLocaleString() ?? '—',
            icon: <Database size={16} className="text-green-400" />,
            sub: 'events consumed',
          },
          {
            label: 'Published',
            value: status?.producer?.records_sent?.toLocaleString() ?? '—',
            icon: <Activity size={16} className="text-cyan-400" />,
            sub: 'producer sent',
          },
          {
            label: 'Partitions',
            value: status?.partitions?.toString() ?? '—',
            icon: <Layers size={16} className="text-purple-400" />,
            sub: 'topic',
          },
          {
            label: 'Uptime',
            value: status?.uptime ?? '—',
            icon: <Activity size={16} className="text-teal-400" />,
            sub: 'stream runtime',
          },
        ].map((k, i) => (
          <GlassCard key={i} className="p-3">
            <div className="flex items-center justify-between mb-2">
              <span className="text-xs text-slate-500 font-dm">{k.label}</span>
              {k.icon}
            </div>
            <div className="text-xl font-bold text-white font-space">{k.value}</div>
            <div className="text-xs text-slate-500 mt-0.5">{k.sub}</div>
          </GlassCard>
        ))}
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <GlassCard className="p-4">
          <div className="flex items-center justify-between mb-4">
            <h3 className="text-sm font-semibold text-slate-200 font-space flex items-center gap-2">
              <TrendingUp size={15} className="text-orange-400" /> Consumer Lag
            </h3>
            <span className="text-xs text-slate-500">Live · 3s interval</span>
          </div>
          {lagHistory.length > 0 ? (
            <ConsumerLagChart data={lagHistory} />
          ) : (
            <div className="h-[220px] flex items-center justify-center text-slate-500 text-sm">Waiting for lag samples…</div>
          )}
        </GlassCard>

        <GlassCard className="p-4">
          <div className="flex items-center justify-between mb-4">
            <h3 className="text-sm font-semibold text-slate-200 font-space flex items-center gap-2">
              <Activity size={15} className="text-blue-400" /> Throughput
            </h3>
            <span className="text-xs text-slate-500">Events/sec</span>
          </div>
          {throughputHistory.length > 0 ? (
            <ThroughputChart data={throughputHistory} />
          ) : (
            <div className="h-[220px] flex items-center justify-center text-slate-500 text-sm">Waiting for throughput samples…</div>
          )}
        </GlassCard>
      </div>

      {windowStatus && (
        <GlassCard className="p-4">
          <h3 className="text-sm font-semibold text-slate-200 font-space flex items-center gap-2 mb-3">
            <Clock size={15} className="text-purple-400" /> Tumbling Window Status
          </h3>
          <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
            <div>
              <div className="text-xs text-slate-500 mb-1">Window Size</div>
              <div className="text-sm font-medium text-white font-mono">{windowStatus.window_size} events</div>
            </div>
            <div>
              <div className="text-xs text-slate-500 mb-1">Current Window</div>
              <div className="text-sm font-medium text-white font-mono">#{windowStatus.current_window}</div>
            </div>
            <div>
              <div className="text-xs text-slate-500 mb-1">Events in Window</div>
              <div className="text-sm font-medium text-white font-mono">{windowStatus.events_in_window}</div>
            </div>
            <div>
              <div className="text-xs text-slate-500 mb-1">Metrics</div>
              <div className="text-sm font-medium text-blue-400 font-mono">{windowStatus.rolling_metrics_status}</div>
            </div>
          </div>
          <div className="mt-3">
            <div className="flex justify-between text-xs text-slate-500 mb-1">
              <span>Window fill</span>
              <span>{windowPct}%</span>
            </div>
            <div className="h-1.5 bg-slate-800 rounded-full overflow-hidden">
              <div
                className="h-full bg-gradient-to-r from-blue-500 to-purple-500 rounded-full transition-all duration-1000"
                style={{ width: `${windowPct}%` }}
              />
            </div>
          </div>
        </GlassCard>
      )}

      <div>
        <h3 className="text-sm font-semibold text-slate-300 font-space flex items-center gap-2 mb-3">
          <Cpu size={15} className="text-blue-400" /> AI Agent Status
          <span className="text-xs text-slate-500 font-normal">({agents.length} agents)</span>
        </h3>
        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-5 gap-3">
          {agents.map((agent) => (
            <AgentCard key={agent.agent_id} agent={agent} />
          ))}
        </div>
      </div>

      <GlassCard>
        <div className="border-b border-slate-800 px-4">
          <div className="flex items-center gap-0">
            {(['events', 'findings'] as const).map((tab) => (
              <button
                key={tab}
                onClick={() => setActiveTab(tab)}
                className={`px-4 py-3 text-sm font-medium border-b-2 transition-colors capitalize ${
                  activeTab === tab
                    ? 'border-blue-500 text-blue-400'
                    : 'border-transparent text-slate-500 hover:text-slate-300'
                }`}
              >
                {tab === 'events' ? `Stream Events (${events.length})` : `AI Findings (${findings.length})`}
              </button>
            ))}
            {activeTab === 'findings' && (
              <div className="ml-auto flex items-center gap-2 py-2 pr-1">
                <span className="text-xs text-slate-500">Filter:</span>
                {['all', 'critical', 'high', 'medium', 'low'].map((sev) => (
                  <button
                    key={sev}
                    onClick={() => setFilterSeverity(sev)}
                    className={`px-2 py-0.5 rounded text-xs capitalize transition-colors ${
                      filterSeverity === sev ? 'bg-blue-600 text-white' : 'text-slate-400 hover:text-white'
                    }`}
                  >
                    {sev}
                  </button>
                ))}
              </div>
            )}
          </div>
        </div>

        {activeTab === 'events' && (
          <div className="divide-y divide-slate-800/50 max-h-80 overflow-y-auto">
            {events.length === 0 ? (
              <div className="p-8 text-center text-slate-500 text-sm">
                No stream events yet — they appear while the producer is publishing.
              </div>
            ) : (
              events.map((ev, i) => (
                <div key={i} className="flex items-start gap-3 px-4 py-2.5 hover:bg-slate-800/30 transition-colors">
                  <div className="mt-0.5">{eventTypeIcon[ev.event_type] ?? <Activity size={13} className="text-slate-500" />}</div>
                  <div className="flex-1 min-w-0">
                    <div className="flex items-center gap-2">
                      <span className="text-xs font-medium text-slate-200 truncate">{ev.message}</span>
                      {ev.severity && (
                        <span className={`text-[10px] px-1.5 py-0.5 rounded border font-medium ${severityColor[ev.severity] ?? ''}`}>
                          {ev.severity}
                        </span>
                      )}
                    </div>
                    <div className="flex items-center gap-3 mt-0.5">
                      <span className="text-[10px] text-slate-500 font-mono">{ev.event_type}</span>
                      {ev.record_id && <span className="text-[10px] text-slate-500 font-mono">· {ev.record_id}</span>}
                    </div>
                  </div>
                  <span className="text-[10px] text-slate-600 font-mono shrink-0">
                    {ev.timestamp ? formatDateTime(ev.timestamp) : '—'}
                  </span>
                </div>
              ))
            )}
          </div>
        )}

        {activeTab === 'findings' && (
          <div className="divide-y divide-slate-800/50 max-h-80 overflow-y-auto">
            {filteredFindings.length === 0 ? (
              <div className="p-8 text-center text-slate-500 text-sm">No findings match this filter</div>
            ) : (
              filteredFindings.map((f, i) => (
                <div key={i} className="flex items-start gap-3 px-4 py-3 hover:bg-slate-800/30 transition-colors">
                  <div
                    className={`w-1.5 h-1.5 rounded-full mt-1.5 shrink-0 ${
                      f.severity === 'critical'
                        ? 'bg-red-500'
                        : f.severity === 'high'
                          ? 'bg-orange-500'
                          : f.severity === 'medium'
                            ? 'bg-yellow-500'
                            : 'bg-blue-500'
                    }`}
                  />
                  <div className="flex-1 min-w-0">
                    <div className="flex items-center gap-2 mb-0.5">
                      <span className="text-xs font-medium text-slate-200">{f.finding_type}</span>
                      <span className={`text-[10px] px-1.5 py-0.5 rounded border ${severityColor[f.severity] ?? severityColor.info}`}>
                        {f.severity}
                      </span>
                      {f.confidence > 0 && <ConfidenceBadge score={f.confidence} />}
                    </div>
                    <p className="text-xs text-slate-400">{f.description}</p>
                    <div className="flex items-center gap-3 mt-1">
                      <span className="text-[10px] text-slate-500">Agent: {agentLabel(f.agent)}</span>
                    </div>
                  </div>
                  <Eye size={13} className="text-slate-600 mt-0.5 shrink-0" />
                </div>
              ))
            )}
          </div>
        )}
      </GlassCard>
    </div>
  );
}
