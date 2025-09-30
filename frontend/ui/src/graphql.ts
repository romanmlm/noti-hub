import { gql } from "@apollo/client";

export const GET_FEEDS = gql`
    query Feeds {
        feeds
    }
`;

export const GET_LATEST = gql`
    query Latest($feed: String!) {
        latest(feed: $feed) { feed value ts }
    }
`;

export const SUB_TELEMETRY = gql`
    subscription Telemetry($feed: String!) {
        telemetry(feed: $feed) { feed value ts }
    }
`;
