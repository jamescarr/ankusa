// @ts-check
const fs = require('node:fs');
const path = require('node:path');

/**
 * Every page of docs/<dir> except its README, in file-name order, as doc ids.
 * @param {string} dir
 */
const pages = (dir) =>
  fs
    .readdirSync(path.join(__dirname, '../docs', dir))
    .filter((file) => file.endsWith('.md') && file !== 'README.md')
    .sort()
    .map((file) => `${dir}/${file.slice(0, -'.md'.length)}`);

/**
 * @param {string} id
 * @param {string} label
 */
const doc = (id, label) => ({type: 'doc', id, label});

/** @type {import('@docusaurus/plugin-content-docs').SidebarsConfig} */
module.exports = {
  docs: [
    doc('README', 'Overview'),
    doc('quickstart', 'Quickstart'),
    doc('architecture', 'Architecture'),
    {
      type: 'category',
      label: 'Using it',
      collapsed: false,
      items: [
        doc('configuration', 'Configuration'),
        doc('deployment', 'Deployment'),
        doc('delivery', 'Delivery'),
        doc('storage', 'Storage'),
        doc('claim-check', 'Claim check'),
        doc('multi-tenancy', 'Multi-tenancy'),
        doc('console', 'Console'),
        doc('integrations', 'Integrations'),
        doc('asyncapi', 'AsyncAPI'),
        doc('elixir', 'Elixir library'),
      ],
    },
    doc('sdks', 'SDKs and API reference'),
    {
      type: 'category',
      label: 'Runbooks',
      link: {type: 'doc', id: 'runbooks/README'},
      items: pages('runbooks'),
    },
    {
      type: 'category',
      label: 'Working on Ankusa',
      items: [
        doc('testing', 'Testing'),
        doc('packaging', 'Packaging'),
        doc('releasing', 'Releasing'),
        doc('critical-review', 'Critical review'),
        {
          type: 'category',
          label: 'Decision records',
          link: {type: 'doc', id: 'adr/README'},
          items: pages('adr'),
        },
      ],
    },
  ],
};
