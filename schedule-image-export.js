/* Shared 1142/1151/1152 schedule PNG exporter.
 * On phones the image is previewed first, so sharing/downloading happens
 * on a fresh user gesture rather than after asynchronous HTML rendering.
 */
(function () {
    'use strict';

    let exporting = false;
    let preview = null;
    let activeUrl = null;
    let activeBlob = null;
    let activeFileName = null;
    let currentOptions = null;

    function notify(message, type) {
        if (currentOptions && typeof currentOptions.status === 'function') {
            currentOptions.status(message, type);
        }
    }

    function loadCanvasLibrary() {
        if (typeof window.html2canvas === 'function') return Promise.resolve(window.html2canvas);
        return new Promise(function (resolve, reject) {
            const script = document.createElement('script');
            script.src = 'https://cdn.jsdelivr.net/npm/html2canvas@1.4.1/dist/html2canvas.min.js';
            script.onload = function () {
                if (typeof window.html2canvas === 'function') resolve(window.html2canvas);
                else reject(new Error('html2canvas is not available'));
            };
            script.onerror = function () { reject(new Error('無法載入圖片產生工具，請檢查網路連線')); };
            document.head.appendChild(script);
        });
    }

    function isMobileDevice() {
        return /iPad|iPhone|iPod|Android/i.test(navigator.userAgent) ||
            (navigator.maxTouchPoints > 1 && /Macintosh/i.test(navigator.userAgent)) ||
            (window.matchMedia && window.matchMedia('(max-width: 768px)').matches);
    }

    function ensureStyles() {
        if (document.getElementById('ncu-schedule-export-styles')) return;
        const style = document.createElement('style');
        style.id = 'ncu-schedule-export-styles';
        style.textContent = [
            '.ncu-export-overlay[hidden]{display:none!important}',
            '.ncu-export-overlay{position:fixed;inset:0;z-index:2147483640;background:rgba(15,23,42,.72);box-sizing:border-box;display:flex;justify-content:center;align-items:center;padding:16px}',
            '.ncu-export-panel{box-sizing:border-box;max-width:min(700px,100%);max-height:min(94vh,920px);width:100%;background:white;color:#1e293b;border-radius:14px;display:flex;flex-direction:column;overflow:hidden;box-shadow:0 14px 50px #0005}',
            '.ncu-export-header{display:flex;align-items:center;justify-content:space-between;gap:8px;padding:12px 16px;border-bottom:1px solid #e2e8f0;flex-shrink:0}',
            '.ncu-export-header h2{font-size:18px;margin:0;color:#1e3a5f}',
            '.ncu-export-close{min-width:60px;min-height:44px;border:1px solid #cbd5e1;border-radius:9px;background:#fff;color:#334155;font-size:14px;font-weight:650;cursor:pointer}',
            '.ncu-export-description{margin:0;padding:9px 16px;color:#475569;font-size:13px;line-height:1.5;flex-shrink:0}',
            '.ncu-export-image-area{flex:1;min-height:0;overflow:auto;background:#f1f5f9;text-align:center;-webkit-overflow-scrolling:touch;padding:10px;box-sizing:border-box}',
            '.ncu-export-image-area img{display:block;width:auto;max-width:100%;height:auto;margin:0 auto;background:white;box-shadow:0 2px 8px #0002}',
            '.ncu-export-actions{display:flex;flex-wrap:wrap;gap:8px;flex-shrink:0;align-items:center;padding:12px 16px calc(12px + env(safe-area-inset-bottom,0px));border-top:1px solid #e2e8f0;background:white}',
            '.ncu-export-action{display:inline-flex;align-items:center;justify-content:center;box-sizing:border-box;flex:1;min-width:120px;min-height:44px;padding:9px 12px;text-align:center;border-radius:9px;border:1px solid #cbd5e1;text-decoration:none;font-size:14px;font-weight:650;color:#334155;background:white;cursor:pointer}',
            '.ncu-export-action.primary{border-color:#2563eb;background:#2563eb;color:white}',
            '.ncu-export-feedback{margin:0;padding:0 16px 10px;min-height:15px;color:#475569;font-size:12px;line-height:1.4}',
            '@media(max-width:768px){.ncu-export-overlay{padding:0;align-items:stretch}.ncu-export-panel{max-width:none;width:100%;height:100vh;height:100dvh;max-height:none;border-radius:0}.ncu-export-header{padding:calc(9px + env(safe-area-inset-top,0px)) 12px 7px}.ncu-export-actions{padding:8px 12px calc(8px + env(safe-area-inset-bottom,0px))}.ncu-export-action{min-width:0;font-size:13px}.ncu-export-description{padding:8px 12px}.ncu-export-feedback{padding:0 12px 8px}}'
        ].join('\n');
        document.head.appendChild(style);
    }

    function closePreview() {
        if (preview) preview.hidden = true;
        if (activeUrl) {
            URL.revokeObjectURL(activeUrl);
            activeUrl = null;
        }
        activeBlob = null;
        activeFileName = null;
        document.body.classList.remove('ncu-export-preview-open');
    }

    function makeButton(text, className, handler) {
        const button = document.createElement('button');
        button.type = 'button';
        button.textContent = text;
        button.className = className;
        button.addEventListener('click', handler);
        return button;
    }

    function buildPreview() {
        ensureStyles();
        if (preview) return preview;

        preview = document.createElement('div');
        preview.className = 'ncu-export-overlay';
        preview.id = 'ncu-export-overlay';
        preview.hidden = true;
        preview.setAttribute('role', 'dialog');
        preview.setAttribute('aria-modal', 'true');
        preview.setAttribute('aria-label', '課表圖片下載');

        const panel = document.createElement('section');
        panel.className = 'ncu-export-panel';
        const header = document.createElement('header');
        header.className = 'ncu-export-header';
        const title = document.createElement('h2');
        title.textContent = '課表圖片已產生';
        header.appendChild(title);
        header.appendChild(makeButton('關閉', 'ncu-export-close', closePreview));
        panel.appendChild(header);

        const description = document.createElement('p');
        description.className = 'ncu-export-description';
        description.textContent = 'iPhone 可點「分享圖片」儲存至照片，或長按圖片儲存。';
        panel.appendChild(description);

        const area = document.createElement('div');
        area.className = 'ncu-export-image-area';
        const image = document.createElement('img');
        image.id = 'ncu-export-preview-image';
        image.alt = '匯出的每週課表';
        area.appendChild(image);
        panel.appendChild(area);

        const actions = document.createElement('div');
        actions.className = 'ncu-export-actions';

        const downloadLink = document.createElement('a');
        downloadLink.id = 'ncu-export-download-link';
        downloadLink.className = 'ncu-export-action primary';
        downloadLink.textContent = '下載 PNG';
        downloadLink.addEventListener('click', function () {
            const feedback = document.getElementById('ncu-export-feedback');
            feedback.textContent = '如果瀏覽器沒有下載，請使用「分享圖片」或長按上方圖片儲存。';
        });
        actions.appendChild(downloadLink);

        const shareButton = makeButton('分享圖片', 'ncu-export-action', shareImage);
        shareButton.id = 'ncu-export-share-button';
        actions.appendChild(shareButton);

        const openLink = document.createElement('a');
        openLink.id = 'ncu-export-open-link';
        openLink.className = 'ncu-export-action';
        openLink.textContent = '開啟圖片';
        openLink.target = '_blank';
        openLink.rel = 'noopener';
        actions.appendChild(openLink);

        actions.appendChild(makeButton('返回課表', 'ncu-export-action', closePreview));
        panel.appendChild(actions);

        const feedback = document.createElement('p');
        feedback.id = 'ncu-export-feedback';
        feedback.className = 'ncu-export-feedback';
        feedback.setAttribute('aria-live', 'polite');
        panel.appendChild(feedback);

        preview.appendChild(panel);
        preview.addEventListener('click', function (event) {
            if (event.target === preview) closePreview();
        });
        document.addEventListener('keydown', function (event) {
            if (event.key === 'Escape' && preview && !preview.hidden) closePreview();
        });
        document.body.appendChild(preview);
        return preview;
    }

    function showPreview(blob, fileName) {
        closePreview();
        buildPreview();
        activeBlob = blob;
        activeFileName = fileName;
        activeUrl = URL.createObjectURL(blob);
        document.getElementById('ncu-export-preview-image').src = activeUrl;
        const download = document.getElementById('ncu-export-download-link');
        download.href = activeUrl;
        download.download = fileName;
        document.getElementById('ncu-export-open-link').href = activeUrl;
        document.getElementById('ncu-export-feedback').textContent = '';
        document.getElementById('ncu-export-share-button').hidden =
            typeof navigator.share !== 'function' || typeof File !== 'function';
        preview.hidden = false;
        document.body.classList.add('ncu-export-preview-open');
    }

    function shareImage() {
        const feedback = document.getElementById('ncu-export-feedback');
        if (!activeBlob || !activeFileName || typeof navigator.share !== 'function') {
            feedback.textContent = '此瀏覽器不支援直接分享，請使用下載 PNG 或長按圖片。';
            return;
        }
        const file = new File([activeBlob], activeFileName, {type:'image/png'});
        if (typeof navigator.canShare === 'function' && !navigator.canShare({files:[file]})) {
            feedback.textContent = '此瀏覽器無法分享 PNG 檔案，請改用下載或長按圖片。';
            return;
        }
        // Called synchronously in the button's click handler: Safari user activation is preserved.
        navigator.share({files:[file], title:'NCU 課表'})
            .then(function () { feedback.textContent = '已完成分享操作。'; })
            .catch(function (error) {
                if (error && error.name === 'AbortError') return;
                console.error('Image sharing failed', error);
                feedback.textContent = '分享未成功，可改用「下載 PNG」或長按圖片儲存。';
            });
    }

    function triggerDownload(blob, fileName) {
        const url = URL.createObjectURL(blob);
        const link = document.createElement('a');
        link.href = url;
        link.download = fileName;
        link.style.display = 'none';
        document.body.appendChild(link);
        link.click();
        link.remove();
        window.setTimeout(function () { URL.revokeObjectURL(url); }, 30000);
    }

    function canvasToBlob(canvas) {
        return new Promise(function (resolve, reject) {
            try {
                canvas.toBlob(function (blob) {
                    if (blob && blob.size > 0) resolve(blob);
                    else reject(new Error('產生的 PNG 檔案是空的'));
                }, 'image/png');
            } catch (error) {
                reject(error);
            }
        });
    }

    async function exportSchedule(options) {
        if (exporting) return;
        exporting = true;
        currentOptions = options || {};
        let clone = null;
        try {
            notify('正在產生圖片…', 'pending');
            const original = document.querySelector('.timetable-container');
            if (!original) throw new Error('找不到課表，無法匯出圖片');
            const html2canvas = await loadCanvasLibrary();

            // Copy outside the mobile-hidden timetable panel. Use a desktop-sized,
            // fully expanded grid even when the user is on the Courses tab.
            clone = original.cloneNode(true);
            clone.classList.add('export-mode');
            clone.style.position = 'fixed';
            clone.style.top = '0px';
            clone.style.left = '0px';
            clone.style.margin = '0';
            clone.style.zIndex = '2147482000';
            clone.style.display = 'block';
            clone.style.overflow = 'visible';
            clone.style.width = '860px';
            clone.style.maxWidth = 'none';
            clone.style.boxSizing = 'border-box';
            clone.style.pointerEvents = 'none';
            clone.setAttribute('data-ncu-export', 'true');
            const grid = clone.querySelector('.timetable');
            if (grid) {
                grid.style.minWidth = '0px';
                grid.style.gridTemplateColumns = '60px repeat(7, minmax(0, 1fr))';
                grid.style.overflow = 'visible';
            }
            document.body.appendChild(clone);

            if (document.fonts && document.fonts.ready) {
                await document.fonts.ready;
            }
            const width = Math.max(860, Math.ceil(clone.scrollWidth));
            const height = Math.max(60, Math.ceil(clone.scrollHeight));
            const preferredScale = isMobileDevice() ? 2 : 2.5;
            const scale = Math.max(1, Math.min(preferredScale, Math.sqrt(12000000 / (width * height))));
            const canvas = await html2canvas(clone, {
                backgroundColor:'#ffffff',
                scale:scale,
                width:width,
                height:height,
                windowWidth:Math.max(1100, width + 100),
                windowHeight:Math.max(window.innerHeight, height + 100),
                scrollX:0,
                scrollY:0,
                useCORS:true,
                logging:false
            });
            if (!canvas || !canvas.width || !canvas.height) {
                throw new Error('課表圖片為空白，請重新整理網頁後重試');
            }
            const blob = await canvasToBlob(canvas);
            const fileName = 'NCU_Schedule_' + new Date().toISOString().slice(0, 10) + '.png';
            clone.remove();
            clone = null;

            if (isMobileDevice()) {
                showPreview(blob, fileName);
                notify('圖片已產生，請選擇儲存方式', 'success');
            } else {
                triggerDownload(blob, fileName);
                notify('已開始下載 PNG 圖片', 'success');
            }
        } catch (error) {
            console.error('Schedule PNG export failed:', error);
            const message = error && error.message ? error.message : '未知錯誤';
            notify('圖片產生失敗', 'error');
            if (currentOptions && typeof currentOptions.error === 'function') {
                currentOptions.error('圖片下載失敗：' + message);
            } else {
                window.alert('圖片下載失敗：' + message);
            }
        } finally {
            if (clone && clone.isConnected) clone.remove();
            exporting = false;
        }
    }

    window.NCUScheduleExporter = { exportSchedule:exportSchedule, closePreview:closePreview };
})();
