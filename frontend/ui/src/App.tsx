import { useEffect, useMemo, useState } from "react";
import { useQuery, useLazyQuery, useSubscription } from "@apollo/client";
import { GET_FEEDS, GET_LATEST, SUB_TELEMETRY } from "./graphql";
import "./styles.css";

type Telemetry = { feed: string; value: number; ts: string };

export default function App() {
    const { data: feedsData, loading: feedsLoading, error: feedsError, refetch } = useQuery<{ feeds: string[] }>(GET_FEEDS, { fetchPolicy: "cache-and-network" });

    const [active, setActive] = useState<string | null>(null);

    useEffect(() => {
        if (!active && feedsData?.feeds?.length) setActive(feedsData.feeds[0]);
    }, [feedsData, active]);

    return (
        <div className="app">
            <div className="panel">
                <div className="row">
                    <h2 className="h">Feeds</h2>
                    <button className="badge" onClick={() => refetch()}>Refresh</button>
                </div>
                {feedsLoading && <div>Loading…</div>}
                {feedsError && <div className="mono">Error: {feedsError.message}</div>}
                {feedsData?.feeds?.length ? feedsData.feeds.map(f => (
                    <div key={f}
                         className={"feed" + (f === active ? " active" : "")}
                         onClick={() => setActive(f)}>
                        {f}
                    </div>
                )) : (!feedsLoading && <div>No feeds yet. Start a publisher.</div>)}
            </div>

            <div className="panel">
                <h2 className="h">Live telemetry</h2>
                {active ? <FeedPanel feed={active} /> : <div>Select a feed.</div>}
            </div>
        </div>
    );
}

function FeedPanel({ feed }: { feed: string }) {
    const [rows, setRows] = useState<Telemetry[]>([]);
    const [getLatest, { data: latestData }] = useLazyQuery<{ latest: Telemetry }>(GET_LATEST, { fetchPolicy: "network-only" });
    const sub = useSubscription<{ telemetry: Telemetry }>(SUB_TELEMETRY, { variables: { feed } });

    // Initialize with latest snapshot whenever feed changes
    useEffect(() => {
        setRows([]);
        getLatest({ variables: { feed } });
    }, [feed]);

    useEffect(() => {
        if (latestData?.latest) {
            setRows(prev => [latestData.latest, ...prev].slice(0, 100));
        }
    }, [latestData]);

    // Push live updates
    useEffect(() => {
        const t = sub.data?.telemetry;
        if (t) {
            setRows(prev => {
                // If we already have this ts at the top, avoid duplicates
                if (prev.length && prev[0].ts === t.ts) return prev;
                return [t, ...prev].slice(0, 100);
            });
        }
    }, [sub.data]);

    const latest = rows[0];

    const fmt = useMemo(() => {
        try {
            return new Intl.DateTimeFormat(undefined, { hour: "2-digit", minute: "2-digit", second: "2-digit" });
        } catch { return null; }
    }, []);

    return (
        <>
            {latest ? (
                <div className="row" style={{ marginBottom: 12 }}>
                    <div>Feed: <span className="badge">{feed}</span></div>
                    <div>Latest value: <span className="mono">{latest.value.toFixed(3)}</span></div>
                    <div>At: <span className="mono">{fmt ? fmt.format(new Date(latest.ts)) : latest.ts}</span></div>
                </div>
            ) : <div>No data yet for <span className="badge">{feed}</span></div>}

            <table className="grid">
                <thead>
                <tr><th>Time</th><th>Value</th></tr>
                </thead>
                <tbody>
                {rows.map((r, i) => (
                    <tr key={r.ts + ":" + i}>
                        <td className="mono">{r.ts}</td>
                        <td className="mono">{r.value}</td>
                    </tr>
                ))}
                </tbody>
            </table>
        </>
    );
}
