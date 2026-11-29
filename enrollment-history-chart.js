window.renderEnrollmentHistoryChart = function(chart, range, records) {
    chart.replaceChildren();
    if (records.length === 0) {
        range.textContent = '';
        chart.textContent = '此課程沒有可用的人數歷史紀錄。';
        return;
    }

    range.textContent = `${records[0].date.slice(0, 10)} - ${records[records.length - 1].date.slice(0, 10)}`;

    const svgNamespace = 'http://www.w3.org/2000/svg';
    const width = 680;
    const height = 270;
    const margin = { top: 16, right: 16, bottom: 42, left: 48 };
    const plotWidth = width - margin.left - margin.right;
    const plotHeight = height - margin.top - margin.bottom;
    const maxCount = Math.max(...records.map(record =>
        Math.max(Number(record.admit_cnt), Number(record.wait_cnt))
    ));
    const tickStep = Math.max(1, Math.ceil(maxCount / 4));
    const yMax = tickStep * 4;
    const svg = document.createElementNS(svgNamespace, 'svg');
    svg.setAttribute('class', 'enrollment-history-svg');
    svg.setAttribute('viewBox', `0 0 ${width} ${height}`);
    svg.setAttribute('role', 'group');
    svg.setAttribute('aria-label', '選課人數趨勢圖。長按圖表或使用方向鍵選擇日期，查看詳細人數。');
    svg.setAttribute('tabindex', '0');
    const details = document.createElement('div');
    details.className = 'enrollment-history-detail';
    details.setAttribute('role', 'status');
    details.setAttribute('aria-live', 'polite');
    details.hidden = true;

    const addSvgElement = (parent, name, attributes, text) => {
        const element = document.createElementNS(svgNamespace, name);
        Object.entries(attributes).forEach(([key, value]) => {
            element.setAttribute(key, value);
        });
        if (text !== undefined) element.textContent = text;
        parent.appendChild(element);
        return element;
    };

    addSvgElement(svg, 'title', {}, '選課人數趨勢');
    addSvgElement(svg, 'rect', {
        x: margin.left,
        y: margin.top,
        width: plotWidth,
        height: plotHeight,
        fill: 'transparent',
        'pointer-events': 'all'
    });
    for (let tick = 0; tick <= 4; tick += 1) {
        const value = tick * tickStep;
        const y = margin.top + plotHeight - (value / yMax) * plotHeight;
        addSvgElement(svg, 'line', {
            x1: margin.left,
            y1: y,
            x2: width - margin.right,
            y2: y,
            stroke: 'var(--border-light)'
        });
        addSvgElement(svg, 'text', {
            x: margin.left - 8,
            y: y + 4,
            'text-anchor': 'end',
            fill: 'var(--text-muted)',
            'font-size': 12
        }, String(value));
    }

    const series = [
        { key: 'admit_cnt', label: '已選', color: '#2563eb' },
        { key: 'wait_cnt', label: '候補', color: '#f97316' }
    ];
    const xForIndex = index => margin.left + (
        records.length === 1 ? plotWidth / 2 : (index / (records.length - 1)) * plotWidth
    );
    const yForValue = value => margin.top + plotHeight - (value / yMax) * plotHeight;
    let selectedIndex = 0;
    const showRecordDetails = index => {
        selectedIndex = Math.max(0, Math.min(records.length - 1, index));
        const record = records[selectedIndex];
        details.replaceChildren();

        const date = document.createElement('strong');
        date.textContent = record.date;
        const counts = document.createElement('span');
        counts.textContent = `已選 ${record.admit_cnt} 人 · 候補 ${record.wait_cnt} 人`;
        const change = document.createElement('span');
        if (selectedIndex === 0) {
            change.textContent = '首次可用紀錄';
        } else {
            const previous = records[selectedIndex - 1];
            const admitDelta = Number(record.admit_cnt) - Number(previous.admit_cnt);
            const waitDelta = Number(record.wait_cnt) - Number(previous.wait_cnt);
            const formatDelta = value => `${value > 0 ? '+' : ''}${value}`;
            change.textContent = `較前次：已選 ${formatDelta(admitDelta)} 人 · 候補 ${formatDelta(waitDelta)} 人`;
        }
        const commit = document.createElement('span');
        commit.textContent = `Git commit：${record.commit || '無資料'}`;
        details.append(date, counts, change, commit);
        details.hidden = false;
    };
    const indexFromPointer = event => {
        const rect = svg.getBoundingClientRect();
        if (!rect.width || records.length === 1) return 0;
        const svgX = ((event.clientX - rect.left) / rect.width) * width;
        return Math.round(((svgX - margin.left) / plotWidth) * (records.length - 1));
    };

    series.forEach(item => {
        const points = records.map((record, index) =>
            `${xForIndex(index)},${yForValue(Number(record[item.key]))}`
        ).join(' ');
        addSvgElement(svg, 'polyline', {
            points,
            fill: 'none',
            stroke: item.color,
            'stroke-width': 2.5,
            'stroke-linecap': 'round',
            'stroke-linejoin': 'round'
        });

        records.forEach((record, index) => {
            const point = addSvgElement(svg, 'circle', {
                cx: xForIndex(index),
                cy: yForValue(Number(record[item.key])),
                r: records.length > 60 ? 1.8 : 2.8,
                fill: item.color
            });
            addSvgElement(point, 'title', {}, `${record.date}: ${item.label} ${record[item.key]} 人`);
        });
    });

    let longPressTimer = null;
    svg.addEventListener('pointerdown', event => {
        if (event.pointerType !== 'touch' && event.pointerType !== 'pen') return;
        const pressedIndex = indexFromPointer(event);
        longPressTimer = setTimeout(() => {
            showRecordDetails(pressedIndex);
            longPressTimer = null;
        }, 500);
    });
    const cancelLongPress = () => {
        if (longPressTimer !== null) {
            clearTimeout(longPressTimer);
            longPressTimer = null;
        }
    };
    svg.addEventListener('pointerup', cancelLongPress);
    svg.addEventListener('pointercancel', cancelLongPress);
    svg.addEventListener('pointerleave', cancelLongPress);
    svg.addEventListener('contextmenu', event => event.preventDefault());
    svg.addEventListener('pointermove', event => {
        if (event.pointerType === 'mouse') {
            showRecordDetails(indexFromPointer(event));
        }
    });
    svg.addEventListener('click', event => {
        if (event.detail === 0) {
            showRecordDetails(selectedIndex);
        } else {
            showRecordDetails(indexFromPointer(event));
        }
    });
    svg.addEventListener('keydown', event => {
        if (event.key === 'ArrowLeft' || event.key === 'ArrowRight') {
            event.preventDefault();
            showRecordDetails(selectedIndex + (event.key === 'ArrowRight' ? 1 : -1));
        } else if (event.key === 'Enter' || event.key === ' ') {
            event.preventDefault();
            showRecordDetails(selectedIndex);
        }
    });

    const dateIndexes = [...new Set([0, Math.floor((records.length - 1) / 2), records.length - 1])];
    dateIndexes.forEach((index, labelIndex) => {
        const anchor = dateIndexes.length === 1 || labelIndex === 1
            ? 'middle'
            : labelIndex === 0 ? 'start' : 'end';
        addSvgElement(svg, 'text', {
            x: xForIndex(index),
            y: height - 12,
            'text-anchor': anchor,
            fill: 'var(--text-muted)',
            'font-size': 12
        }, records[index].date.slice(5, 10));
    });

    chart.appendChild(svg);
    chart.appendChild(details);
    const legend = document.createElement('div');
    legend.className = 'enrollment-history-legend';
    series.forEach(item => {
        const entry = document.createElement('span');
        entry.className = 'enrollment-history-legend-item';
        const swatch = document.createElement('span');
        swatch.className = 'enrollment-history-legend-swatch';
        swatch.style.backgroundColor = item.color;
        entry.append(swatch, `${item.label} ${records[records.length - 1][item.key]} 人`);
        legend.appendChild(entry);
    });
    chart.appendChild(legend);
};
