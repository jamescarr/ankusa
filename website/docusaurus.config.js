// @ts-check
// The documentation site. docs/ is rendered in place: the same Markdown GitHub
// and HexDocs (ExDoc extras) render, so nothing here may require frontmatter
// or MDX in those files.
const {themes: prismThemes} = require('prism-react-renderer');

const REPO = 'https://github.com/jamescarr/ankusa';

/** @type {import('@docusaurus/types').Config} */
const config = {
  title: 'Ankusa',
  tagline: "Don't fight the traffic. Steer it.",
  favicon: 'ankusa.png',

  url: 'https://jamescarr.github.io',
  baseUrl: '/ankusa/',
  organizationName: 'jamescarr',
  projectName: 'ankusa',
  // GitHub Pages serves <path>/index.html for <path>/; with `false` a page and
  // the directory of its children share one name (docs.html beside docs/).
  trailingSlash: true,

  onBrokenLinks: 'throw',
  onBrokenAnchors: 'throw',
  onDuplicateRoutes: 'throw',

  // The logo lives at the repository root, where the README uses it.
  staticDirectories: ['../static'],

  i18n: {defaultLocale: 'en', locales: ['en']},

  markdown: {
    // .md is CommonMark, not MDX: the docs use <https://…> autolinks and raw
    // <a id> anchors, and must stay plain Markdown for GitHub and HexDocs.
    format: 'detect',
    // `:word:` is an Elixir atom or a key separator in these docs far more
    // often than an emoji.
    emoji: false,
    hooks: {
      onBrokenMarkdownLinks: 'throw',
      onBrokenMarkdownImages: 'throw',
    },
  },

  presets: [
    [
      'classic',
      /** @type {import('@docusaurus/preset-classic').Options} */
      ({
        docs: {
          path: '../docs',
          routeBasePath: 'docs',
          sidebarPath: './sidebars.js',
          // Keep adr/0001-… in the URL and the doc id.
          numberPrefixParser: false,
          editUrl: ({docPath}) => `${REPO}/edit/main/docs/${docPath}`,
        },
        blog: false,
        theme: {customCss: './src/css/custom.css'},
      }),
    ],
  ],

  themes: [
    [
      require.resolve('@easyops-cn/docusaurus-search-local'),
      {
        hashed: true,
        indexBlog: false,
        docsRouteBasePath: '/docs',
        docsDir: '../docs',
        highlightSearchTermsOnTargetPage: true,
      },
    ],
  ],

  themeConfig:
    /** @type {import('@docusaurus/preset-classic').ThemeConfig} */
    ({
      image: 'ankusa.png',
      colorMode: {respectPrefersColorScheme: true},
      navbar: {
        title: 'Ankusa',
        logo: {alt: 'Ankusa', src: 'ankusa.svg'},
        items: [
          {type: 'docSidebar', sidebarId: 'docs', position: 'left', label: 'Docs'},
          {type: 'doc', docId: 'quickstart', position: 'left', label: 'Quickstart'},
          {type: 'doc', docId: 'sdks', position: 'left', label: 'SDKs'},
          {href: 'https://hexdocs.pm/ankusa', position: 'right', label: 'HexDocs'},
          {href: REPO, position: 'right', label: 'GitHub'},
        ],
      },
      footer: {
        links: [
          {label: 'Documentation', to: '/docs/'},
          {label: 'GitHub', href: REPO},
          {label: 'HexDocs', href: 'https://hexdocs.pm/ankusa'},
          {label: 'Docker Hub', href: 'https://hub.docker.com/r/jamescarr/ankusa'},
          {label: 'License', href: `${REPO}/blob/main/LICENSE`},
        ],
        copyright: 'Ankusa is Apache 2.0 licensed.',
      },
      docs: {sidebar: {hideable: true}},
      tableOfContents: {minHeadingLevel: 2, maxHeadingLevel: 4},
      prism: {
        theme: prismThemes.github,
        darkTheme: prismThemes.dracula,
        // Fence languages used in docs/ that prism-react-renderer does not bundle.
        additionalLanguages: ['elixir', 'bash', 'docker', 'promql', 'ruby', 'java', 'clojure', 'php'],
      },
    }),
};

module.exports = config;
