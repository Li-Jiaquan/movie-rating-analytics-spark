const palette = ["#65d1ff", "#3d8bff", "#ffbf69", "#ff78b2", "#78f0c8", "#9f86ff"];

function formatNumber(value) {
  return Number.isInteger(value) ? String(value) : Number(value).toFixed(2);
}

function createSummaryCard(label, value, desc) {
  const card = document.createElement("article");
  card.className = "summary-card";
  card.innerHTML = `
    <div class="summary-label">${label}</div>
    <div class="summary-value">${value}</div>
    <div class="summary-desc">${desc}</div>
  `;
  return card;
}

function renderSummary(summary) {
  const grid = document.getElementById("summaryGrid");
  const cards = [
    createSummaryCard("电影总数", summary.movieCount, "当前样本中共有电影条目"),
    createSummaryCard("评分总数", summary.ratingCount, "Kafka 采集并落地的评分记录"),
    createSummaryCard("最热门电影", summary.topMovieRatingCount, `${summary.topMovie}`),
    createSummaryCard("最高均分电影", summary.bestMovieAvgRating, `${summary.bestMovie}`)
  ];
  cards.forEach((card) => grid.appendChild(card));
}

function renderBarChart(containerId, rows, valueKey, labelKey, formatter = formatNumber) {
  const container = document.getElementById(containerId);
  container.innerHTML = "";
  const maxValue = Math.max(...rows.map((item) => Number(item[valueKey])), 1);

  rows.forEach((item) => {
    const row = document.createElement("div");
    row.className = "bar-row";
    const value = Number(item[valueKey]);
    const width = `${(value / maxValue) * 100}%`;

    row.innerHTML = `
      <div class="bar-label" title="${item[labelKey]}">${item[labelKey]}</div>
      <div class="bar-track">
        <div class="bar-fill" style="width:${width}"></div>
      </div>
      <div class="bar-value">${formatter(value)}</div>
    `;
    container.appendChild(row);
  });
}

function renderDonut(items) {
  const donut = document.getElementById("ratingBucketDonut");
  const legend = document.getElementById("ratingBucketLegend");
  donut.innerHTML = "";
  legend.innerHTML = "";
  const total = items.reduce((sum, item) => sum + Number(item.count), 0);

  let current = 0;
  const segments = items.map((item, index) => {
    const percent = total === 0 ? 0 : (Number(item.count) / total) * 100;
    const start = current;
    current += percent;
    return `${palette[index % palette.length]} ${start}% ${current}%`;
  });

  donut.style.background = `conic-gradient(${segments.join(", ")})`;

  const center = document.createElement("div");
  center.className = "donut-center";
  center.innerHTML = `<strong>${total}</strong><span>总评分数</span>`;
  donut.appendChild(center);

  items.forEach((item, index) => {
    const percent = total === 0 ? 0 : (Number(item.count) / total) * 100;
    const row = document.createElement("div");
    row.className = "legend-item";
    row.innerHTML = `
      <span class="legend-color" style="background:${palette[index % palette.length]}"></span>
      <span class="legend-name">${item.bucket}</span>
      <span class="legend-value">${item.count} (${percent.toFixed(2)}%)</span>
    `;
    legend.appendChild(row);
  });
}

function renderLineChart(containerId, rows, labelKey, valueKey) {
  const container = document.getElementById(containerId);
  container.innerHTML = "";
  const width = 620;
  const height = 180;
  const padding = 24;
  const values = rows.map((item) => Number(item[valueKey]));
  const max = Math.max(...values, 1);
  const min = 0;
  const range = Math.max(max - min, 1);
  const tickCount = 5;
  const labelStride = rows.length <= 12 ? 1 : Math.ceil(rows.length / 8);
  const ticks = Array.from({ length: tickCount }, (_, index) => {
    const value = (max / (tickCount - 1)) * (tickCount - 1 - index);
    const y = padding + (index * (height - padding * 2)) / (tickCount - 1);
    return { value, y };
  });

  const points = rows.map((item, index) => {
    const x = rows.length === 1
      ? width / 2
      : padding + (index * (width - padding * 2)) / (rows.length - 1);
    const y = height - padding - ((Number(item[valueKey]) - min) / range) * (height - padding * 2);
    return { x, y, label: item[labelKey], value: item[valueKey] };
  });

  const linePath = points.map((point, index) => `${index === 0 ? "M" : "L"} ${point.x} ${point.y}`).join(" ");
  const areaPath = `${linePath} L ${points[points.length - 1].x} ${height - padding / 2} L ${points[0].x} ${height - padding / 2} Z`;

  container.innerHTML = `
    <svg class="line-svg" viewBox="0 0 ${width} ${height}" preserveAspectRatio="none">
      ${ticks.map((tick) => `
        <line class="grid-line" x1="${padding}" y1="${tick.y}" x2="${width - padding}" y2="${tick.y}"></line>
        <text class="grid-text" x="2" y="${tick.y + 4}">${formatNumber(tick.value)}</text>
      `).join("")}
      <path class="line-area" d="${areaPath}"></path>
      <path class="line-path" d="${linePath}"></path>
      ${points.map((point) => `<circle class="line-dot" cx="${point.x}" cy="${point.y}" r="5"></circle>`).join("")}
    </svg>
    <div class="axis-labels">
      ${rows.map((item, index) => {
        const label = index % labelStride === 0 || index === rows.length - 1 ? item[labelKey] : "";
        return `<span title="${item[labelKey]}">${label}</span>`;
      }).join("")}
    </div>
  `;
}

function renderTable(rows) {
  const tbody = document.getElementById("genreTop3Table");
  tbody.innerHTML = "";
  rows.forEach((row) => {
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>${row.genre}</td>
      <td>${row.title}</td>
      <td>${formatNumber(row.avgRating)}</td>
      <td>${row.ratingCount}</td>
      <td><span class="rank-chip">#${row.rankNo}</span></td>
    `;
    tbody.appendChild(tr);
  });
}

async function bootstrap() {
  let data;

  try {
    const response = await fetch("./data/dashboard.json");
    if (!response.ok) {
      throw new Error(`HTTP ${response.status}`);
    }
    data = await response.json();
  } catch (error) {
    const embedded = document.getElementById("dashboard-data");
    if (!embedded) {
      throw error;
    }
    data = JSON.parse(embedded.textContent);
  }

  const yearTrendRows = [...data.yearTrend].sort((a, b) => Number(a.year) - Number(b.year));
  const dailyTrendRows = [...data.dailyRatingTrend].sort((a, b) => a.date.localeCompare(b.date));

  renderSummary(data.summary);
  renderBarChart("hotMovieChart", data.hotMovies, "ratingCount", "title");
  renderBarChart("highScoreChart", data.highScoreMovies, "avgRating", "title");
  renderBarChart("genreAvgChart", data.genreAvgRating, "avgRating", "genre");
  renderDonut(data.ratingBucket);
  renderLineChart("yearTrendChart", yearTrendRows, "year", "count");
  renderLineChart("dailyTrendChart", dailyTrendRows, "date", "count");
  renderTable(data.genreTop3);
}

bootstrap().catch((error) => {
  console.error("加载可视化数据失败：", error);
  document.body.insertAdjacentHTML(
    "beforeend",
    '<div style="position:fixed;right:16px;bottom:16px;padding:12px 16px;border-radius:12px;background:#b42318;color:#fff;z-index:999;">页面数据加载失败，请检查 dashboard.json 或内嵌数据是否存在。</div>'
  );
});
