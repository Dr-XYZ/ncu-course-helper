/* 三學期共用的教室課表；各頁僅傳入該學期的課程資料。 */
(function () {
  'use strict';
  const PERIODS = ['1','2','3','4','Z','5','6','7','8','9','A','B','C','D'];
  const DAYS = ['日','一','二','三','四','五','六'];
  const P = new Map(PERIODS.map((v,i)=>[v,i]));
  const compareRooms = new Intl.Collator('zh-TW',{numeric:true,sensitivity:'base'});
  const index = new Map();
  let rooms = [], dialog = null, restoreFocus = null;
  const norm = value => String(value || '').trim().toUpperCase();

  function expand(raw) {
    const periods = new Set();
    String(raw).split(',').forEach(part => {
      const range = part.match(/^([1-9A-DZ])[-~]([1-9A-DZ])$/);
      if (range && P.has(range[1]) && P.has(range[2])) {
        const a=P.get(range[1]), b=P.get(range[2]);
        for(let i=Math.min(a,b);i<=Math.max(a,b);i++) periods.add(i);
      } else {
        for(const ch of part) if(P.has(ch)) periods.add(P.get(ch));
      }
    });
    return [...periods].sort((a,b)=>a-b);
  }

  function parseMeetings(text) {
    // 例如「一34/E1-123 五6/E1-123」；不同日期可能使用不同教室。
    const re=/([一二三四五六日])\s*([0-9A-Z,~\-]+)\s*\/\s*([^\s]+)/g;
    const seen=new Set(), result=[];
    let m;
    while((m=re.exec(String(text||'')))!==null) {
      const day=DAYS.indexOf(m[1]), room=norm(m[3]);
      if(day<0 || !room || /[*＊]/.test(room)) continue;
      expand(m[2]).forEach(period=>{
        const key=room+'|'+day+'|'+period;
        if(!seen.has(key)){seen.add(key);result.push({room,day,period});}
      });
    }
    return result;
  }

  function setCourses(courses) {
    index.clear();
    (Array.isArray(courses)?courses:[]).forEach((course,n)=>{
      const id=String(course['課程編號'] || 'item-'+n);
      parseMeetings(course['上課時間/教室']).forEach(m=>{
        if(!index.has(m.room)) index.set(m.room,new Map());
        const slots=index.get(m.room), key=m.day+':'+m.period;
        if(!slots.has(key)) slots.set(key,new Map());
        slots.get(key).set(id,course);
      });
    });
    rooms=[...index.keys()].sort(compareRooms.compare);
    const choices=document.getElementById('ncu-room-options');
    if(choices){
      choices.replaceChildren();
      rooms.forEach(room=>{
        const option=document.createElement('option');
        option.value=room;
        choices.appendChild(option);
      });
    }
  }

  function el(tag,cls,text) {
    const node=document.createElement(tag);
    if(cls) node.className=cls;
    if(text!==undefined) node.textContent=String(text);
    return node;
  }

  function courseURL(course) {
    const url=String(course.url||'');
    if(/^https:\/\/cis\.ncu\.edu\.tw\/Course\//.test(url)) return url;
    return 'https://cis.ncu.edu.tw/Course/main/support/courseDetail.html?crs='+
      encodeURIComponent(String(course['課程編號']||''));
  }

  function showRoom(room){
    const grid=document.getElementById('ncu-room-grid');
    const status=document.getElementById('ncu-room-status');
    grid.replaceChildren();
    const slots=index.get(room);
    if(!slots){
      status.textContent=rooms.length?'沒有這間教室，請從清單選擇完整名稱。':'本學期尚無教室資料。';
      return;
    }
    const unique=new Set();
    grid.appendChild(el('div','ncu-rc ncu-rc-label','節次'));
    DAYS.forEach(day=>grid.appendChild(el('div','ncu-rc ncu-rc-day','星期'+day)));
    PERIODS.forEach((period,p)=>{
      grid.appendChild(el('div','ncu-rc ncu-rc-period',period));
      DAYS.forEach((day,d)=>{
        const cell=el('div','ncu-rc ncu-rc-slot');
        const lessons=slots.get(d+':'+p);
        if(lessons){
          cell.classList.add('occupied');
          if(lessons.size>1)cell.classList.add('overlap');
          lessons.forEach((course,id)=>{
            unique.add(id);
            const a=el('a','ncu-rc-course');
            a.href=courseURL(course);
            a.rel='noopener noreferrer';
            a.target='_blank';
            a.title='查看學校課程資訊';
            a.appendChild(el('strong','',course['課程名稱']||'未命名課程'));
            a.appendChild(el('span','',course['授課教師']||'教師未定'));
            cell.appendChild(a);
          });
        }
        grid.appendChild(cell);
      });
    });
    const overlap=[...slots.values()].some(lessons=>lessons.size>1);
    status.textContent=room+'｜'+unique.size+' 門課，'+slots.size+' 個已排課時段'+
      (overlap?'（部分時段有多門課）':'');
  }

  function search(){
    const input=document.getElementById('ncu-room-input'), q=norm(input.value);
    const status=document.getElementById('ncu-room-status');
    if(!q){
      status.textContent='請輸入或選擇教室。';
      document.getElementById('ncu-room-grid').replaceChildren();
      return;
    }
    const exact=rooms.find(room=>norm(room)===q);
    const partial=exact?[exact]:rooms.filter(room=>norm(room).includes(q));
    if(partial.length===1){
      input.value=partial[0];
      showRoom(partial[0]);
    }else{
      document.getElementById('ncu-room-grid').replaceChildren();
      status.textContent=partial.length?'找到 '+partial.length+' 間教室，請選擇完整名稱。':'找不到符合的教室。';
    }
  }

  function close(){
    if(!dialog) return;
    dialog.hidden=true;
    document.body.classList.remove('ncu-room-open');
    if(restoreFocus && document.contains(restoreFocus)) restoreFocus.focus();
  }
  function open(){
    if(!dialog)return;
    restoreFocus=document.activeElement;
    dialog.hidden=false;
    document.body.classList.add('ncu-room-open');
    document.getElementById('ncu-room-input').focus();
    if(!rooms.length)document.getElementById('ncu-room-status').textContent='課程資料尚未載入。';
  }

  function install(){
    const sidebar=document.querySelector('.sidebar');
    if(!sidebar || document.getElementById('ncu-room-overlay'))return;
    const launch=el('button','ncu-room-launch','🏫 查看教室課表');
    launch.type='button';
    launch.addEventListener('click',open);
    sidebar.insertBefore(launch,sidebar.querySelector('.tabs'));

    const style=el('style');
    style.textContent=[
      '.ncu-room-launch{flex-shrink:0;margin:10px 14px;padding:11px;border:1px solid #bfd4f0;border-radius:9px;background:#eaf2ff;color:#1e4b84;font:600 14px sans-serif;cursor:pointer}',
      '.ncu-room-launch:hover{background:#dbeafe}',
      '.ncu-room-overlay[hidden]{display:none!important}',
      '.ncu-room-overlay{position:fixed;inset:0;z-index:2500;background:rgba(15,23,42,.6);display:flex;align-items:center;justify-content:center;padding:10px;box-sizing:border-box}',
      '.ncu-room-panel{display:flex;flex-direction:column;box-sizing:border-box;width:min(1160px,100%);height:min(90vh,900px);background:#fff;color:#1e293b;border-radius:12px;overflow:hidden;box-shadow:0 16px 60px #0004}',
      '.ncu-room-title{display:flex;align-items:center;justify-content:space-between;padding:12px 18px;border-bottom:1px solid #e2e8f0}',
      '.ncu-room-title h2{margin:0;font-size:20px;color:#1d4e89}',
      '.ncu-room-close{border:0;background:transparent;font-size:26px;color:#475569;cursor:pointer}',
      '.ncu-room-controls{padding:12px 18px;display:flex;align-items:center;gap:10px;flex-wrap:wrap}',
      '.ncu-room-controls label{font-size:14px;font-weight:600}',
      '.ncu-room-controls input{flex:1;min-width:145px;max-width:350px;padding:9px 10px;border:1px solid #cbd5e1;border-radius:7px;font-size:15px}',
      '.ncu-room-search{padding:9px 16px;border:0;border-radius:7px;background:#2563eb;color:#fff;font-size:14px;cursor:pointer}',
      '.ncu-room-status{font-size:13px;color:#475569;padding:0 18px 10px;min-height:18px}',
      '.ncu-room-scroll{flex:1;min-height:0;margin:0 12px;overflow:auto;overscroll-behavior:contain;border:1px solid #e2e8f0;border-radius:8px}',
      '.ncu-room-grid{display:grid;grid-template-columns:46px repeat(7,minmax(105px,1fr));grid-auto-rows:minmax(60px,auto);min-width:800px;gap:1px;background:#dbe3ec}',
      '.ncu-rc{box-sizing:border-box;background:#fff;min-width:0;padding:5px;font-size:12px}',
      '.ncu-rc-label,.ncu-rc-day,.ncu-rc-period{background:#f1f5f9;display:flex;align-items:center;justify-content:center;font-weight:700;color:#334155;position:sticky}',
      '.ncu-rc-label,.ncu-rc-day{top:0;z-index:3}',
      '.ncu-rc-period{left:0;z-index:2}',
      '.ncu-rc-label{left:0;z-index:4}',
      '.ncu-rc-slot.occupied{background:#f8fafc}',
      '.ncu-rc-slot.overlap{background:#fff7ed}',
      '.ncu-rc-course{display:flex;flex-direction:column;gap:3px;margin-bottom:4px;padding:5px;border-left:3px solid #3b82f6;border-radius:5px;background:#e0ecfa;color:#1e40af;text-decoration:none;overflow-wrap:anywhere}',
      '.ncu-rc-course:last-child{margin-bottom:0}',
      '.ncu-rc-course strong{font-size:11px;line-height:1.35}',
      '.ncu-rc-course span{font-size:10px;color:#475569}',
      '.ncu-rc-course:hover{text-decoration:underline}',
      '.ncu-rc-slot.overlap .ncu-rc-course{background:#ffedd5;border-left-color:#f97316;color:#7c2d12}',
      '.ncu-room-note{padding:9px 18px;font-size:12px;color:#64748b;line-height:1.45}',
      'body.ncu-room-open{overflow:hidden}',
      '@media(max-width:600px){.ncu-room-panel{height:95vh}.ncu-room-controls{padding:9px 12px}.ncu-room-title{padding:9px 12px}.ncu-room-scroll{margin:0 6px}.ncu-room-note{padding:7px 12px}}'
    ].join('\n');
    document.head.appendChild(style);
    dialog=el('div','ncu-room-overlay');
    dialog.id='ncu-room-overlay';
    dialog.hidden=true;
    dialog.setAttribute('role','dialog');
    dialog.setAttribute('aria-modal','true');
    dialog.setAttribute('aria-label','教室課表');
    dialog.innerHTML=[
      '<section class="ncu-room-panel">',
      '<div class="ncu-room-title"><h2>教室課表</h2><button type="button" class="ncu-room-close" aria-label="關閉">×</button></div>',
      '<div class="ncu-room-controls"><label for="ncu-room-input">教室</label>',
      '<input id="ncu-room-input" type="text" list="ncu-room-options" autocomplete="off" placeholder="例如 E1-123">',
      '<datalist id="ncu-room-options"></datalist><button id="ncu-room-search" class="ncu-room-search" type="button">查詢</button></div>',
      '<div class="ncu-room-status" id="ncu-room-status" aria-live="polite">請輸入或選擇教室。</div>',
      '<div class="ncu-room-scroll"><div class="ncu-room-grid" id="ncu-room-grid"></div></div>',
      '<div class="ncu-room-note">依該學期公布的課程資料整理，並非教室借用紀錄或空堂保證。點選課程可查看學校資訊。</div>',
      '</section>'
    ].join('');
    document.body.appendChild(dialog);
    dialog.querySelector('.ncu-room-close').addEventListener('click',close);
    dialog.addEventListener('click',event=>{if(event.target===dialog)close();});
    document.getElementById('ncu-room-search').addEventListener('click',search);
    document.getElementById('ncu-room-input').addEventListener('change',search);
    document.getElementById('ncu-room-input').addEventListener('keydown',event=>{if(event.key==='Enter')search();});
    document.addEventListener('keydown',event=>{if(event.key==='Escape'&&dialog&&!dialog.hidden)close();});
  }
  window.NCURoomTimetable={open,close,setCourses,parseMeetings,getRooms:()=>rooms.slice(),getRoomSlots:room=>index.get(norm(room))};
  if(document.readyState==='loading')document.addEventListener('DOMContentLoaded',install);
  else install();
})();
