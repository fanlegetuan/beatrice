import { defineConfig } from 'vitepress'

// 中文按词切分，本地搜索才能搜中文（minisearch 默认按空格切）。
// 函数会按源码序列化下发到浏览器，所以不能引用外面的变量。
const tokenize = (text: string) =>
  [...new Intl.Segmenter('zh-CN', { granularity: 'word' }).segment(text)]
    .filter((s) => s.isWordLike)
    .map((s) => s.segment)

export default defineConfig({
  lang: 'zh-CN',
  title: 'Beatrice 使用文档',
  description: '团队内部的 AI 工作台：个人对话和数字员工协作',
  // 控制面在 /help/ 下托管（/docs 是接口文档）
  base: '/help/',
  cleanUrls: false,
  head: [['link', { rel: 'icon', type: 'image/png', href: '/help/favicon.png' }]],
  lastUpdated: false,
  themeConfig: {
    logo: '/img/logo.png',
    siteTitle: 'Beatrice 文档',
    outline: { level: [2, 3], label: '本页目录' },
    docFooter: { prev: '上一页', next: '下一页' },
    darkModeSwitchLabel: '外观',
    sidebarMenuLabel: '目录',
    returnToTopLabel: '回到顶部',
    search: {
      provider: 'local',
      options: {
        miniSearch: { options: { tokenize }, searchOptions: { tokenize, prefix: true, fuzzy: 0.1 } },
        translations: {
          button: { buttonText: '搜索文档', buttonAriaLabel: '搜索文档' },
          modal: {
            noResultsText: '没有找到相关结果',
            resetButtonTitle: '清除',
            footer: { selectText: '选择', navigateText: '切换', closeText: '关闭' },
          },
        },
      },
    },
    nav: [
      { text: '快速上手', link: '/guide/quickstart' },
      { text: '个人模式', link: '/solo/chat' },
      { text: '团队模式', link: '/team/overview' },
      { text: '常见问题', link: '/faq' },
    ],
    sidebar: [
      {
        text: '开始使用',
        items: [
          { text: '认识 Beatrice', link: '/guide/what-is-beatrice' },
          { text: '快速上手', link: '/guide/quickstart' },
          { text: '核心概念', link: '/guide/concepts' },
        ],
      },
      {
        text: '个人模式',
        items: [
          { text: '和 AI 对话', link: '/solo/chat' },
          { text: '项目与工作区', link: '/solo/projects' },
          { text: '引擎、模型与权限', link: '/solo/models' },
          { text: '目标与计划模式', link: '/solo/goal' },
          { text: '管理任务', link: '/solo/tasks' },
          { text: '协同模式', link: '/solo/collab' },
          { text: '自动化', link: '/solo/automation' },
          { text: '记忆', link: '/solo/memory' },
          { text: '让 AI 操作你的电脑', link: '/solo/desktop-tools' },
          { text: 'Skills 与插件', link: '/solo/skills-plugins' },
          { text: '提交反馈', link: '/solo/feedback' },
        ],
      },
      {
        text: '团队模式',
        items: [
          { text: '团队模式怎么运转', link: '/team/overview' },
          { text: '团队空间与成员', link: '/team/spaces' },
          { text: '数字员工', link: '/team/employees' },
          { text: '任务', link: '/team/issues' },
          { text: '分配、评论与 @', link: '/team/collaborate' },
          { text: '项目与资源', link: '/team/projects' },
          { text: '目标', link: '/team/goals' },
          { text: '小队', link: '/team/squads' },
          { text: '对话与 Amadeus', link: '/team/chat' },
          { text: '自动化', link: '/team/autopilots' },
          { text: '工作流与唤醒', link: '/team/workflows' },
          { text: '收件箱与通知', link: '/team/inbox' },
          { text: 'Skills', link: '/team/skills' },
          { text: '团队模板与复制', link: '/team/templates' },
          { text: '接入钉钉 / 泛微 E10 / 飞书', link: '/team/channels' },
          { text: '用量与额度', link: '/team/usage' },
          { text: '让 AI 帮你管团队空间', link: '/team/ai-ops' },
          { text: '命令面板与快捷键', link: '/team/shortcuts' },
        ],
      },
      {
        text: '客户端',
        items: [
          { text: '安装、登录与更新', link: '/client/install' },
          { text: '设置', link: '/client/settings' },
        ],
      },
      { text: '常见问题', link: '/faq' },
    ],
  },
})
