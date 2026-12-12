'use strict'
const $=q=>document.querySelector(q), main=$('main'), dialog=$('dialog'), form=$('form')
const paths=[
'M3 10L12 3 21 10V21H15V14H9V21H3Z',
'M3 7H21V20H3ZM8 7V4H16V7M3 12Q12 16 21 12M12 12V15',
'M3 14L10 11 10 5Q12 -1 14 5L14 11 21 14V16L14 15 13 20 16 22H8L11 20 10 15 3 16Z',
'M9 3L10 1H14L15 4 18 5 21 5 23 9 21 11V14L23 16 20 20 17 19 15 20 14 23H10L9 20 6 19 3 20 1 16 3 14V10L1 8 4 4 7 5ZM16 12A4 4 0 1 0 8 12A4 4 0 1 0 16 12',
'M3 5H21V21H3ZM3 10H21M8 3V7M16 3V7',
'M4 16L16 4Q18 2 21 6L8 19 3 21ZM14 6L18 10',
'M4 12H20M12 4V20','M9 5L16 12 9 19','M4 5H20V17H4ZM2 19H22','M5 5L19 19M19 5L5 19','M15 5L8 12 15 19']
const icon=(i,n=22)=>`<svg width="${n}" height="${n}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linejoin="round" stroke-linecap="round" aria-hidden="true"><path d="${paths[i]}"/></svg>`
$('#month').innerHTML=icon(4,17)+'Январь 2027'
const names=['Главная','Работа','Билеты','Настройки'],items=['Авиабилет','MacBook'],labels=['Авиабилет, ₽','MacBook, ₽','Жильё в месяц, ₽','Питание в день, ₽','Коммунальные в месяц, ₽','Прочее в месяц, ₽','Дней проживания','Будняя смена, ₽','Выходная смена, ₽']
const key='vn.finance.1',init={version:1,balance:0,rates:[30000,70000,12000,350,1000,2000,60,4000,2000],bought:[null,null],debt:0,cutoff:'',paid:0,shifts:{},history:{},quote:null}
const pad=n=>String(n).padStart(2,'0'),iso=d=>[d.getFullYear(),pad(d.getMonth()+1),pad(d.getDate())].join('-'),today=()=>iso(new Date()),date=d=>new Date(d+'T12:00:00'),rub=n=>n.toLocaleString('ru-RU',{maximumFractionDigits:2})+' ₽',dayWord=n=>n%100>=11&&n%100<=14?'дней':n%10===1?'день':[2,3,4].includes(n%10)?'дня':'дней'
let s=JSON.parse(JSON.stringify(init)),tab=0,month=date(today().slice(0,8)+'01'),timer
function toast(t){if(dialog.open){let error=form.querySelector('.error');if(!error){error=document.createElement('p');error.className='red error';form.append(error)}error.textContent=t;return}$('#toast').textContent=t;clearTimeout(timer);timer=setTimeout(()=>$('#toast').textContent='',4500)}
function calc(v=s){
 const [a,b,h,f,u,o,d]=v.rates,monthly=h+u+o+30*f,living=Math.ceil(monthly*d/30)
 const spent=v.bought.reduce((t,x)=>t+(x?x.cost:0),0),need=(v.bought[0]?0:a)+(v.bought[1]?0:b),goal=living+need+spent,budget=v.balance-need
 return {monthly,living,goal,budget,days:monthly?Math.max(0,Math.floor(budget*30/monthly)):Infinity,left:Math.max(0,living-budget),percent:goal?Math.min(100,Math.floor((v.balance+spent)*100/goal)):100,due:v.debt+Object.values(v.shifts).reduce((a,b)=>a+b,0)-v.paid}
}
const amount=n=>Number.isSafeInteger(n)&&n>=0&&n<=1e12,validDate=d=>typeof d==='string'&&/^\d{4}-\d\d-\d\d$/.test(d)&&iso(date(d))===d
function valid(v){
 const map=(m,fn)=>m&&m.constructor===Object&&Object.entries(m).every(([d,n])=>validDate(d)&&amount(n)&&fn(d,n))
 return v.version===1&&[v.balance,v.paid,v.debt].every(amount)&&Array.isArray(v.rates)&&v.rates.length===9&&v.rates.every(amount)&&v.rates[6]>0&&v.rates[6]<=36500&&Array.isArray(v.bought)&&v.bought.length===2&&v.bought.every(x=>x===null||amount(x.cost)&&typeof x.debit==='boolean')&&(v.cutoff===''?!v.debt:validDate(v.cutoff))&&map(v.shifts,d=>d>v.cutoff)&&map(v.history,(d,n)=>n>0)&&(v.quote===null||amount(v.quote.price)&&v.quote.price>0&&Number.isFinite(Date.parse(v.quote.at))&&typeof v.quote.auto==='boolean')&&amount(calc(v).due)&&Number.isSafeInteger(calc(v).monthly*v.rates[6])
}
try{let raw=localStorage.getItem(key);if(raw){const v=JSON.parse(raw);if(!valid(v))throw Error();s=v}}catch{toast('Не удалось прочитать данные браузера')}
function update(fn){
 const v=JSON.parse(JSON.stringify(s));fn(v)
 if(!valid(v)){toast('Проверьте суммы. Долг и баланс не могут стать отрицательными.');return false}
 try{localStorage.setItem(key,JSON.stringify(v))}catch{return toast('Нет места или хранилище недоступно')}
 s=v;dialog.close();render();return true
}
const row=(x,y,c='')=>`<div class="row ${c}">${x}${y}</div>`,line='<div class="line"></div>',field=(title,value,min=0,id='amount',max=1e12)=>`<label>${title}<input required name="${id}" type="number" inputmode="numeric" min="${min}" max="${max}" step="1" value="${value}"></label>`
function modal(title,body,save,action='Сохранить'){
 form.innerHTML=row('<h2>'+title+'</h2>',`<button aria-label="Закрыть" type="button" onclick="dialog.close()">${icon(9)}</button>`)+body+'<button class="primary">'+action+'</button>'
 form.onsubmit=e=>{e.preventDefault();const data=Object.fromEntries(new FormData(form));save(+data.amount,data)}
 dialog.showModal()
}
function cash(add){modal(add?'Пополнить баланс':'Изменить баланс',field(add?'Сумма поступления, ₽':'Фактический баланс, ₽',add?'':s.balance,add?1:0),n=>update(v=>v.balance=n+(add?v.balance:0)))}
function purchase(i){
 const x=s.bought[i]
 if(x)return modal(items[i],'<p>Отменить отметку о покупке? '+(x.debit?'На баланс вернётся '+rub(x.cost):'Баланс останется прежним')+'.</p>',()=>update(v=>{if(x.debit)v.balance+=x.cost;v.bought[i]=null}),'Отменить покупку')
 modal(items[i],field('Фактическая стоимость, ₽',s.rates[i])+'<label>Оплата<select name="mode"><option value="yes">Списать с баланса</option><option value="no">Уже списано</option></select></label>',(cost,d)=>update(v=>{let debit=d.mode==='yes';if(debit)v.balance-=cost;v.bought[i]={cost,debit}}),'Подтвердить покупку')
}
function home(){
 const {monthly,living,goal,budget,days,left,percent,due}=calc()
 return `<section class="hero"><small>Фактический баланс</small><div class="row"><h1>${rub(s.balance)}</h1><button aria-label="Изменить баланс" onclick="cash(false)">${icon(5,19)}</button></div><button class="primary" onclick="cash(true)">${icon(6,19)} Пополнить</button></section>
 <button class="strip" onclick="go(1)"><span class="tile mint">${icon(1,19)}</span>Невыплаченная зарплата<b>${rub(due)}</b>${icon(7,16)}</button>
 <section>${row('<h2>Цель поездки</h2>','<h2 class="green">'+percent+'%</h2>')}<strong>${rub(goal)}</strong><div class="bar"><div style="width:${percent}%"></div></div>${row('<small>Осталось накопить</small>','<b>'+rub(left)+'</b>')}</section>
 <h2 class="title">Обязательные покупки</h2><div class="grid">${items.map((name,i)=>`<section class="purchase"><div class="row"><span class="tile">${icon(i?8:2,20)}</span><b>${name}</b></div><strong>${rub(s.bought[i]?.cost??s.rates[i])}</strong>${row('<small>Куплено</small>',`<button role="switch" aria-label="${name}" aria-checked="${!!s.bought[i]}" class="switch ${s.bought[i]?'on':''}" onclick="purchase(${i})"></button>`)}</section>`).join('')}</div>
 <section><h2>Проживание во Вьетнаме</h2><strong class="green">${days===Infinity?'Без лимита':days+' '+dayWord(days)}</strong>${row('<small>Доступный бюджет</small>','<b>'+rub(Math.max(0,budget))+'</b>')}${budget<0?'<p class="red">До оплаты покупок не хватает '+rub(-budget)+'</p>':''}${line}<p>${rub(monthly/30)} в день · ${rub(living)} за ${s.rates[6]} ${dayWord(s.rates[6])}</p><p class="space">Это финансовая оценка. Соблюдайте действующий визовый режим Вьетнама.</p></section>`
}
function payout(){modal('Получение зарплаты',field('Выплата, ₽',calc().due,1,'amount',calc().due),n=>update(v=>{v.paid+=n;v.balance+=n}),'Зачислить на баланс')}
function debt(){modal('Начальный долг',field('Сумма до учёта смен, ₽',s.debt)+`<label>Включительно по дату<input type="date" name="cut" required max="${today()}" value="${s.cutoff||iso(new Date(Date.now()-86400000))}"></label><p>Все смены по эту дату уже входят в долг. При нулевой сумме ограничение снимается.</p>`,(n,d)=>{if(n&&Object.keys(s.shifts).some(k=>k<=d.cut))return toast('Эти даты уже содержат смены. Укажите более раннюю дату.');update(v=>{v.debt=n;v.cutoff=n?d.cut:''})})}
function shift(d){
 const exists=d in s.shifts
 modal(date(d).toLocaleDateString('ru',{day:'numeric',month:'long',year:'numeric'}),field('Стоимость смены, ₽',s.shifts[d]??s.rates[[0,6].includes(date(d).getDay())?8:7])+(exists?`<button type="button" class="red" onclick="update(v=>delete v.shifts['${d}'])">Удалить смену</button>`:''),n=>update(v=>v.shifts[d]=n),exists?'Сохранить':'Добавить смену')
}
function work(){
 let html='Пн Вт Ср Чт Пт Сб Вс'.split(' ').map(x=>'<small>'+x+'</small>').join('')+'<i></i>'.repeat((month.getDay()+6)%7),sum=0
 for(let d=new Date(month);d.getMonth()===month.getMonth();d.setDate(d.getDate()+1)){
 let k=iso(d);sum+=s.shifts[k]||0
 html+=`<button class="${k in s.shifts?'mint':''} ${k===today()?'today':''}" ${k>s.cutoff&&k<=today()?'':'disabled'} onclick="shift('${k}')">${d.getDate()}</button>`
 }
 return `<section><small>Невыплаченная зарплата</small><strong>${rub(calc().due)}</strong><button class="primary space" onclick="payout()" ${calc().due?'':'disabled'}>Получить зарплату</button>${line}<button class="row" style="width:100%" onclick="debt()">Начальный долг <span>${rub(s.debt)} ›</span></button>${s.cutoff?'<p>Смены по '+date(s.cutoff).toLocaleDateString('ru')+' включены в долг</p>':''}</section><section><div class="row"><button aria-label="Назад" onclick="month.setMonth(month.getMonth()-1);render()">${icon(10)}</button><h3 style="text-transform:capitalize">${month.toLocaleDateString('ru',{month:'long',year:'numeric'})}</h3><button aria-label="Вперёд" onclick="month.setMonth(month.getMonth()+1);render()">${icon(7)}</button></div><div class="calendar">${html}</div>${line}${row('<small>Начислено за месяц</small>','<b>'+rub(sum)+'</b>')}<p class="space">Нажмите на дату, чтобы добавить или изменить смену.</p></section>`
}
function settings(){
 return `<section><h2>Настройки</h2><form id="rates" class="space">${['Покупки','Проживание','Ставки за смену'].map((h,i)=>'<h3>'+h+'</h3><div class="grid stack">'+[ [0,1],[2,3,4,5,6],[7,8] ][i].map(j=>j<2&&s.bought[j]?'<p>'+items[j]+' · оплачено '+rub(s.bought[j].cost)+'</p>':field(labels[j],s.rates[j],j===6?1:0,'r'+j,j===6?36500:1e9)).join('')+'</div>').join('')}<button class="primary">Сохранить настройки</button></form></section><section><h3>Резервная копия</h3><p class="space">Данные хранятся только в этом браузере. Перед очисткой данных сайта сохраните копию.</p><div class="grid space"><button class="secondary" onclick="backup()">Экспорт JSON</button><button class="secondary" onclick="$('#file').click()">Импорт JSON</button></div><input hidden type="file" id="file" accept=".json,application/json" onchange="restore(this)"></section>`
}
function backup(){
 const a=document.createElement('a');a.download='vietnam-'+today()+'.json';a.href=URL.createObjectURL(new Blob([JSON.stringify(s)],{type:'application/json'}));document.body.append(a);a.click();a.remove();setTimeout(()=>URL.revokeObjectURL(a.href),60000)
}
async function restore(el){
 try{const v=JSON.parse(await el.files[0].text());if(!valid(v))throw Error()
 modal('Восстановить данные?','<p>Текущие данные заменятся содержимым файла. Баланс копии — '+rub(v.balance)+'.</p>',()=>update(x=>{for(const k of Object.keys(init))x[k]=v[k]}),'Восстановить')
 }catch{toast('Некорректная резервная копия')}el.value=''
}
window.addEventListener('storage',e=>{if(e.key===key&&e.newValue){const data=JSON.parse(e.newValue);if(valid(data)){dialog.close();s=data;render();toast('Данные обновлены в другой вкладке')}}})
function render(){
 $('nav').innerHTML=names.map((n,i)=>`<button class="${i===tab?'green':''}" onclick="go(${i})">${icon(i,23)}${n}</button>`).join('')
 main.innerHTML=[home,work,tickets,settings][tab]()
 if(tab===2)showFlights()
 if(tab===3)$('#rates').onsubmit=e=>{e.preventDefault();let data=new FormData(e.target);if(update(v=>{v.rates.forEach((n,j)=>{if(data.has('r'+j))v.rates[j]=+data.get('r'+j)})}))toast('Настройки сохранены')}
}
function go(i){tab=i;render();window.scrollTo(0,0);if(i===2)refresh()}
const moscow=t=>new Date(+new Date(t)+10800000).toISOString().slice(0,10)
function record(v,price,at,auto){
 const k=moscow(at);v.history[k]=Math.min(v.history[k]||Infinity,price)
 v.quote={price,at,auto};if(!v.bought[0])v.rates[0]=price
}
function manual(){modal('Цена авиабилета',field('Проверенная цена, ₽',s.rates[0],1),n=>update(v=>record(v,n,new Date().toISOString(),false)))}
function tickets(){
 const q=s.quote,now=Date.now(),a=s.history[moscow(now)],b=s.history[moscow(now-86400000)],delta=a-b
 const diff=a&&b?`<p class="${delta>0?'red':delta<0?'green':''}">${delta>0?'+':''}${rub(delta)} (${delta>0?'+':''}${(100*delta/b).toFixed(2).replace('.',',')}%) за сутки</p>`:'<p>Нет данных для сравнения</p>'
 return `<section><h2>Москва → Нячанг</h2><p class="space">Все аэропорты → Камрань (CXR) · В одну сторону</p><p>12–14 января 2027 и соседние даты. Прибытие до 16 января, 12:00 по времени Вьетнама.</p>${line}<small>${a?'Минимум сегодня · Москва':q?'Последняя цена':'Ориентир для расчёта'}</small><h1>${rub(a||q?.price||s.rates[0])}</h1>${diff}
 <p class="space">${q?(q.auto?'Кэш Aviasales':'Введено вручную')+' · '+rub(q.price)+' · '+new Date(q.at).toLocaleString('ru')+' ('+Math.max(0,Math.floor((now-Date.parse(q.at))/3600000))+' ч назад)':'Подтверждённых цен пока нет.'}</p>
 ${s.bought[0]?'<p>Билет куплен. Цена в цели зафиксирована.</p>':''}
 <div class="grid space"><button class="primary" onclick="refresh(true)">Обновить</button><button class="secondary" onclick="manual()">Ввести цену</button></div></section>
 <section><h2>Варианты перелёта</h2><p class="space">Кэш Aviasales за 48 часов. Прибытие рассчитано по длительности. Перед оплатой проверьте расписание, багаж и итоговую цену.</p><div id="offers"></div><a class="space" href="https://www.aviasales.ru/search/MOW1201CXR1" target="_blank" rel="noreferrer">Поиск на Aviasales ↗</a></section>`
}
let flights=null
function showFlights(){
 if(!$('#offers'))return
 const fmt=(t,z)=>new Date(t).toLocaleString('ru',{timeZone:z,day:'numeric',month:'short',hour:'2-digit',minute:'2-digit'})
 $('#offers').innerHTML=flights?'<p>Данные от '+new Date(flights.at).toLocaleString('ru')+'</p>'+flights.list.map(x=>line+'<h2>'+rub(x.price)+'</h2><p class="space">Вылет · '+fmt(x.start,'Europe/Moscow')+' МСК<br>Прибытие · '+fmt(x.end,'Asia/Ho_Chi_Minh')+' (Вьетнам)<br>'+Math.floor(x.minutes/60)+' ч '+x.minutes%60+' мин · Пересадки — '+x.stops+'<br>Багаж неизвестен</p><a target="_blank" rel="noreferrer">Проверить и купить ↗</a>').join(''):'<p class="space">Нет доступных предложений</p>'
 $('#offers').querySelectorAll('a').forEach((a,i)=>a.href='https://www.aviasales.com'+flights.list[i].link)
}
async function refresh(force=false){
 try{
 const res=await fetch('./prices.json',{cache:'no-store',signal:window.AbortSignal?.timeout?.(10000)})
 if(!res.ok)throw Error()
 const data=await res.json()
 if(!validDate(moscow(data.at))||!data.list.length||!data.list.every(x=>amount(x.price)&&x.price>0&&amount(x.minutes)&&amount(x.stops)&&x.link.startsWith('/search/')&&Date.parse(x.end)<=Date.parse('2027-01-16T05:00Z')))throw Error()
 flights=data
 if((!s.quote||Date.parse(data.at)>Date.parse(s.quote.at))&&!dialog.open&&tab!==3)update(v=>{
 for(const [d,n] of Object.entries(data.daily||{}))if(validDate(d)&&amount(n)&&n)v.history[d]=Math.min(v.history[d]||Infinity,n)
 record(v,data.list[0].price,data.at,true)
 })
 showFlights();if(force)toast('Загружена последняя доступная сводка')
 }catch{if(force)toast('Сводка недоступна. Можно ввести цену вручную.')}
}
render();refresh();setInterval(()=>{if(!document.hidden)refresh()},4*3600000)
if('serviceWorker' in navigator)navigator.serviceWorker.register('./sw.js').catch(()=>toast('Офлайн-режим недоступен'))
