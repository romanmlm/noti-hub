import { ApolloClient, InMemoryCache, split, HttpLink } from "@apollo/client";
import { GraphQLWsLink } from "@apollo/client/link/subscriptions";
import { createClient } from "graphql-ws";
import { getMainDefinition } from "@apollo/client/utilities";

const GRAPHQL_URL = import.meta.env.VITE_GRAPHQL_URL || "http://localhost:8080/graphql";

// Derive ws URL from http(s) for convenience.
function toWs(url: string): string {
    if (url.startsWith("https://")) return "wss://" + url.slice("https://".length);
    if (url.startsWith("http://")) return "ws://" + url.slice("http://".length);
    return url.replace(/^http/, "ws");
}

const http = new HttpLink({ uri: GRAPHQL_URL });

const ws = new GraphQLWsLink(createClient({
    url: toWs(GRAPHQL_URL),
    keepAlive: 10000
}));

const link = split(
    ({ query }) => {
        const def = getMainDefinition(query);
        return def.kind === "OperationDefinition" && def.operation === "subscription";
    },
    ws,
    http
);

export const client = new ApolloClient({
    link,
    cache: new InMemoryCache({ addTypename: false })
});
