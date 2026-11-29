import React, {useEffect, useState} from 'react';
import Layout from '@theme/Layout';
import Link from '@docusaurus/Link';
import '@fontsource-variable/bricolage-grotesque/opsz.css';

import overview from '../../../docs/diagrams/overview.png';
import sinks from '../../../docs/diagrams/sinks.png';
import fleet from '../../../docs/diagrams/fleet.png';
import multiTenancy from '../../../docs/diagrams/multi-tenancy.png';
import requestPath from '../../../docs/diagrams/request-path.png';
import sdkConsumer from '../../../docs/diagrams/sdk-consumer.png';

import styles from './index.module.css';

const STATEMENT =
  'Ankusa is a self-hosted webhook receiver. Every hook is on disk before the provider gets its 2xx, then delivered to the broker you already run.';

// Alt text is the text docs/ and README.md already use for each diagram.
const ALT = {
  overview:
    'Provider posts to the edge; the batcher group-commits the hook to the local store and the provider gets 201 only after the fsync. Dispatch delivers due rows to sinks, dead-lettering give-ups, and writes bodies too large for a queue message to the blob store as claim packs; the compactor archives hooks to the same blob store as segments.',
  sinks:
    'Dispatch gives every selected sink its own delivery row and sends Sink.Message v1 (for HTTP, the raw signed body) to a Kafka topic, RabbitMQ exchange, JetStream subject, SQS queue, Pub/Sub topic, Redis channel or HTTP receiver, counting it delivered only when the destination confirms.',
  fleet:
    'A load balancer lands each hook on one of N all-role nodes; each node fsyncs to its own store and volume, publishes to the shared broker after the commit, archives under its own prefix in one bucket, optionally shares routes, sources and fleet limits through Redis, and workers redeem claims at one gateway.',
  multiTenancy:
    "A per-customer catch URL is resolved into a route with a tenant, bound to its source, charged to that tenant's quota and stored under it; dispatch delivers with the tenant in context to that tenant's own destination, and erasing a tenant deletes its rows and claims behind a tombstone.",
  requestPath:
    'Numbered request path: the router refuses oversize, unknown or rate-limited requests before the body, the resolver maps the URL to a source and tenant, the verifier applies on_verify_failure, dedupe drops provider retries, and the group commit fsyncs before 201.',
  sdkConsumer:
    'On the queue path the SDK decodes Sink.Message v1, sends malformed messages to a poison channel, and passes the inline body or the claim-redeemed, sha256-checked bytes to your idempotent handler; on the HTTP path it verifies the signature first; admin, routes and sources clients drive the control APIs.',
};

// The three durability modes, from the table in README.md.
const MODES = [
  {
    id: 'disk',
    note: 'default',
    tone: 'sky',
    means: <>fsynced in this node&rsquo;s local store</>,
    survives: (
      <>
        process crash and power loss on this host. A lost host loses the hooks acked since the last backup &mdash; all
        of them if backup is off.
      </>
    ),
    needs: <>local disk</>,
  },
  {
    id: 'dual',
    tone: 'steel2',
    means: (
      <>
        fsynced here <strong>and</strong> confirmed in the Kafka intake log
      </>
    ),
    survives: <>loss of this host, unless every in-sync replica of the log is lost with it</>,
    needs: (
      <>
        Kafka with <code>replication.factor ≥ 3</code>, <code>min.insync.replicas ≥ 2</code>; backup on
      </>
    ),
  },
  {
    id: 'none',
    tone: 'steel',
    means: <>every sink confirmed, in the request</>,
    survives: <>whatever the sink durably holds; the provider is the retry</>,
    needs: <>a sink whose confirm means durable</>,
  },
];

const FEATURES = [
  {
    title: 'Verify',
    to: '/docs/configuration/#sources',
    text: 'HMAC presets for Stripe, GitHub, Shopify, Slack and Standard Webhooks, any other HMAC scheme described in config, Ed25519 or RSA signatures, bearer tokens, or mTLS client certificates.',
  },
  {
    title: 'Throttle',
    to: '/docs/configuration/#rate-limits',
    text: 'Per tenant, per client IP, per source and per node, in hooks or bytes per second, with a tenant’s quota shared across the fleet when you want it.',
  },
  {
    title: 'Dedupe',
    to: '/docs/configuration/#sources',
    text: 'Provider retries are dropped on the provider’s own event id, on one node or across the fleet.',
  },
  {
    title: 'Route',
    to: '/docs/multi-tenancy/',
    text: 'One catch URL per customer, a route pinned to a provider’s published IP ranges, sources added through the admin API without a redeploy.',
    picture: {src: multiTenancy, width: 3000, height: 2294, alt: ALT.multiTenancy},
  },
  {
    title: 'Scale out',
    to: '/docs/deployment/',
    text: 'A fleet is more of the same container behind a load balancer: each node has its own volume, its own store and its own admin API.',
    picture: {src: fleet, width: 2874, height: 2678, alt: ALT.fleet},
  },
  {
    title: 'Operate',
    to: '/docs/runbooks/',
    text: 'Prometheus metrics, an alert rule set with a runbook behind every alert, backups with signed manifests, and a Helm chart.',
  },
];

// Each tile of the proof board is one of the drills CI runs.
const DRILLS = ['Fill the disk', 'Kill the node under load', 'Cut the power', 'Lose a node mid-run', 'Run for an hour'];

// The "Reference" column of docs/sdks.md.
const SDKS = [
  {language: 'TypeScript', host: 'npmjs.com', href: 'https://www.npmjs.com/package/ankusa'},
  {language: 'Python', host: 'pypi.org', href: 'https://pypi.org/project/ankusa/'},
  {language: 'Rust', host: 'docs.rs', href: 'https://docs.rs/ankusa'},
  {language: 'Ruby', host: 'rubygems.org', href: 'https://rubygems.org/gems/ankusa-sdk'},
  {language: 'Go', host: 'pkg.go.dev', href: 'https://pkg.go.dev/github.com/jamescarr/ankusa/packages/sdk-go'},
  {language: 'PHP', host: 'packagist.org', href: 'https://packagist.org/packages/jamescarr/ankusa'},
  {language: 'Elixir', host: 'HexDocs', href: 'https://hexdocs.pm/ankusa_sdk'},
  {language: 'Java', host: 'javadoc.io', href: 'https://javadoc.io/doc/io.github.jamescarr/ankusa-sdk'},
  {language: 'Clojure', host: 'cljdoc', href: 'https://cljdoc.org/d/io.github.jamescarr/ankusa-clj'},
];

const YAML = `sources:
  demo:
    verify: {type: none}
    on_verify_failure: accept_flag
    sinks:
      - type: kafka
        brokers: [redpanda:9092]
        topic: ankusa.events     # exists before the first hook: the sink never creates a topic
        inline_max_bytes: 8192   # a larger body travels by claim check`;

/**
 * The goad from static/ankusa.svg, without its tile, drawn upright and turned
 * `turn` degrees about its centre. It is the page's one motif.
 */
function Goad({turn = 45, className, viewBox = '0 0 512 512'}) {
  return (
    <svg className={className} viewBox={viewBox} aria-hidden="true" focusable="false">
      <g transform={`rotate(${turn} 256 256)`}>
        <path d="M256 -26 L274 80 L268 136 L244 136 L238 80 Z" fill="#DCE8F7" />
        <path d="M256 -26 L256 136 L244 136 L238 80 Z" fill="#AFC3DE" />
        <path
          d="M266 134 C320 116 362 146 362 196 C362 228 340 250 294 258 C322 238 336 218 334 196 C332 168 304 160 266 174 Z"
          fill="#DCE8F7"
        />
        <path
          d="M294 258 C322 238 336 218 334 196 C332 168 304 160 266 174 L266 163 C308 152 344 166 347 196 C349 222 332 244 294 258 Z"
          fill="#AFC3DE"
        />
        <rect x="241" y="172" width="30" height="298" fill="#1F7AEC" />
        <rect x="246" y="182" width="6" height="284" rx="3" fill="#62A6FF" />
        <path
          d="M238 128 C246 122 266 122 274 128 L280 150 C281 168 272 180 256 182 C240 180 231 168 232 150 Z"
          fill="#F5B301"
        />
        <ellipse cx="245" cy="150" rx="4" ry="13" fill="#FFD75E" />
        <rect x="236" y="236" width="40" height="16" rx="5" fill="#F5B301" />
        <rect x="236" y="380" width="40" height="10" rx="4" fill="#F5B301" />
        <rect x="236" y="396" width="40" height="10" rx="4" fill="#F5B301" />
        <rect x="237" y="466" width="38" height="12" rx="4" fill="#F5B301" />
        <circle cx="256" cy="500" r="25" fill="#F5B301" />
        <circle cx="248" cy="491" r="7" fill="#FFD75E" />
      </g>
    </svg>
  );
}

function Plate({picture, className = ''}) {
  return (
    <figure className={`${styles.plate} ${className}`}>
      <img src={picture.src} width={picture.width} height={picture.height} alt={picture.alt} loading="lazy" />
    </figure>
  );
}

function Hero() {
  return (
    <section className={styles.hero} aria-labelledby="hero-title">
      <div className={styles.card}>
        <h1 id="hero-title" className={`${styles.display} ${styles.rise}`} style={{'--i': 0}}>
          Don&rsquo;t fight the traffic. Steer it.
        </h1>
        <div className={styles.cardFoot}>
          <p className={`${styles.lead} ${styles.rise}`} style={{'--i': 1}}>
            {STATEMENT}
          </p>
          <div className={`${styles.actions} ${styles.rise}`} style={{'--i': 2}}>
            <Link className={styles.button} to="/docs/quickstart/">
              Run the quickstart
            </Link>
            <Link className={styles.textLink} to="/docs/architecture/">
              Read the architecture
            </Link>
          </div>
        </div>
      </div>
      <div className={styles.stage}>
        <Goad className={styles.stageGoad} />
        <div className={styles.terminal} data-ui>
          <pre>
            <code>{`curl -XPOST localhost:4000/webhooks/demo -H 'content-type: application/json' -d '{"id":"evt_1"}'`}</code>
          </pre>
          <pre className={styles.ack}>
            <code>{'{"id":"01a0...","status":"accepted"}'}</code>
          </pre>
          <p className={styles.ackNote}>returned only after the store fsync</p>
        </div>
      </div>
    </section>
  );
}

function ModeTable() {
  return (
    <table className={styles.modeTable}>
      <thead>
        <tr>
          <th scope="col">
            <code>wal.type</code>
          </th>
          <th scope="col">
            <code>201 accepted</code> means
          </th>
          <th scope="col">An acked hook survives</th>
          <th scope="col">Needs</th>
        </tr>
      </thead>
      <tbody>
        {MODES.map((mode) => (
          <tr key={mode.id}>
            <th scope="row">
              <code>{mode.id}</code>
              {mode.note ? ` (${mode.note})` : null}
            </th>
            <td>{mode.means}</td>
            <td>{mode.survives}</td>
            <td>{mode.needs}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function ModeSwitch() {
  const [mode, setMode] = useState('disk');
  const current = MODES.find((m) => m.id === mode);
  return (
    <div className={styles.switchRoot}>
      <div className={styles.bar} data-ui role="group" aria-label="wal.type">
        {MODES.map((m) => (
          <button
            key={m.id}
            type="button"
            className={`${styles.segment} ${styles[m.tone]}`}
            aria-pressed={m.id === mode}
            onClick={() => setMode(m.id)}>
            <span className={styles.segmentName}>{m.id}</span>
            {m.note ? <span className={styles.segmentNote}>{m.note}</span> : null}
          </button>
        ))}
      </div>
      <dl className={`${styles.facts} ${styles[current.tone]}`} aria-live="polite">
        <div>
          <dt>
            <code>201 accepted</code> means
          </dt>
          <dd>{current.means}</dd>
        </div>
        <div>
          <dt>An acked hook survives</dt>
          <dd>{current.survives}</dd>
        </div>
        <div>
          <dt>Needs</dt>
          <dd>{current.needs}</dd>
        </div>
      </dl>
    </div>
  );
}

// Server-rendered markup is the table of all three modes; once the page is
// interactive it becomes the switch.
function Durability() {
  const [interactive, setInteractive] = useState(false);
  useEffect(() => setInteractive(true), []);
  return interactive ? <ModeSwitch /> : <ModeTable />;
}

function HowItWorks() {
  return (
    <section className={styles.how} aria-labelledby="how-title">
      <div className={styles.howHead}>
        <h2 id="how-title" className={`${styles.head} ${styles.reveal}`}>
          A 2xx means it is stored
        </h2>
        <div className={`${styles.howIntro} ${styles.reveal} ${styles.reveal2}`}>
          <p className={styles.body}>
            Which store is one config key, <code>wal.type</code>. A node that cannot keep the promise answers{' '}
            <code>503</code> with <code>Retry-After</code> instead of a <code>2xx</code>.
          </p>
          <Link className={styles.textLink} to="/docs/architecture/">
            Guarantees and failure modes
          </Link>
        </div>
      </div>
      <div className={styles.reveal}>
        <Durability />
      </div>
      <Plate
        picture={{src: overview, width: 2204, height: 1784, alt: ALT.overview}}
        className={`${styles.howPicture} ${styles.reveal}`}
      />
    </section>
  );
}

function Showcase() {
  return (
    <section className={styles.split} aria-labelledby="sinks-title">
      <h2 id="sinks-title" className={styles.splitHead}>
        <span className={styles.splitLeft}>Onto the broker</span>{' '}
        <span className={styles.splitRight}>you already run</span>
      </h2>
      <div className={styles.splitDark}>
        <p className={`${styles.lead} ${styles.reveal}`}>
          Give a source a sink and every hook becomes a message: Kafka, RabbitMQ, NATS JetStream, SQS, Google Pub/Sub,
          Redis pub/sub, or a signed HTTP POST. A broker outage is retried; a long one lands in a dead-letter queue you
          can replay with one call.
        </p>
        <pre className={`${styles.yaml} ${styles.reveal} ${styles.reveal2}`}>
          <code>{YAML}</code>
        </pre>
        <Link className={`${styles.textLink} ${styles.onDark}`} to="/docs/delivery/">
          Delivery, retries and dead letters
        </Link>
      </div>
      <div className={styles.splitLight}>
        <Plate picture={{src: sinks, width: 2202, height: 2258, alt: ALT.sinks}} className={styles.reveal} />
      </div>
    </section>
  );
}

function Features() {
  return (
    <section className={styles.features} aria-labelledby="features-title">
      <h2 id="features-title" className={`${styles.display} ${styles.featuresHead}`}>
        Per source, set in YAML
      </h2>
      <ol className={styles.featureRows}>
        {FEATURES.map((feature) => (
          <li key={feature.title} className={`${styles.featureRow} ${styles.reveal}`}>
            <div className={styles.featureText}>
              <h3 className={styles.head}>
                <Link to={feature.to}>{feature.title}</Link>
              </h3>
              <p className={styles.body}>{feature.text}</p>
            </div>
            {feature.picture ? <Plate picture={feature.picture} className={styles.featurePlate} /> : null}
          </li>
        ))}
      </ol>
    </section>
  );
}

function Proof() {
  return (
    <section className={styles.proof} aria-labelledby="proof-title">
      <ul className={styles.board}>
        <li className={`${styles.tile} ${styles.tileHead}`}>
          <h2 id="proof-title" className={styles.head}>
            Every acked hook must read back
          </h2>
        </li>
        {DRILLS.map((drill) => (
          <li key={drill} className={`${styles.tile} ${styles.tileName}`}>
            <span>{drill}</span>
          </li>
        ))}
        <li className={`${styles.tile} ${styles.tileLink}`}>
          <Link to="/docs/testing/">What each suite covers</Link>
        </li>
      </ul>
      <div className={styles.proofBody}>
        <p className={`${styles.lead} ${styles.reveal}`}>
          CI fills the disk, kills the node with <code>kill -9</code> under load, and cuts the power on a device-mapper
          volume, then reads back every hook the node acknowledged. Every night a two-node fleet loses a node mid-run and
          an hour-long soak fails on one missing hook.
        </p>
        <Plate
          picture={{src: requestPath, width: 3000, height: 2920, alt: ALT.requestPath}}
          className={styles.reveal}
        />
      </div>
    </section>
  );
}

function Workers() {
  return (
    <section className={styles.workers} aria-labelledby="workers-title">
      <div className={styles.workersColumn}>
        <h2 id="workers-title" className={`${styles.lead} ${styles.workersHead}`}>
          Workers in any language
        </h2>
        <p className={`${styles.body} ${styles.reveal}`}>
          A consumer reads from the queue and fetches large bodies from the claim-check gateway without holding storage
          credentials. Each SDK&rsquo;s reference lives with its registry.
        </p>
        <ul className={styles.rows}>
          {SDKS.map((sdk) => (
            <li key={sdk.language}>
              <Link className={styles.row} href={sdk.href}>
                <span className={styles.dot} aria-hidden="true" />
                <span className={styles.rowName}>{sdk.language}</span>
                <span className={styles.rowValue}>{sdk.host}</span>
              </Link>
            </li>
          ))}
        </ul>
        <Link className={styles.textLink} to="/docs/sdks/">
          SDKs and API reference
        </Link>
      </div>
      <Plate
        picture={{src: sdkConsumer, width: 1764, height: 3000, alt: ALT.sdkConsumer}}
        className={`${styles.workersPlate} ${styles.reveal}`}
      />
    </section>
  );
}

function Close() {
  return (
    <section className={styles.close} aria-labelledby="close-title">
      <Goad className={styles.closeGoad} turn={90} viewBox="-10 222 556 144" />
      <div className={styles.closeText}>
        <h2 id="close-title" className={styles.display}>
          Ankusa
        </h2>
        <p className={styles.lead}>
          <span lang="sa">अंकुश</span> (aṅkuśa) is Sanskrit for &ldquo;hook&rdquo; or &ldquo;goad&rdquo;: the curved tool
          a mahout uses to steer an elephant. Webhook traffic behaves like the elephant. It is large, it arrives on its
          own schedule, and it will not wait for you.
        </p>
      </div>
    </section>
  );
}

export default function Home() {
  return (
    <Layout title="Webhook ingestion you can steer" description={STATEMENT}>
      <main className={styles.page}>
        <Hero />
        <HowItWorks />
        <Showcase />
        <Features />
        <Proof />
        <Workers />
        <Close />
      </main>
    </Layout>
  );
}
