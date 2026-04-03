const $=s=>document.querySelector(s);
const fmt={
    usd:n=>n>=1?"$"+n.toLocaleString("en-US",{minimumFractionDigits:2,maximumFractionDigits:2}):"$"+n.toFixed(6),
    vol:n=>{if(n>=1e9)return"$"+(n/1e9).toFixed(1)+"B";if(n>=1e6)return"$"+(n/1e6).toFixed(1)+"M";return"$"+n.toLocaleString()},
    pct:n=>(n>=0?"+":"")+n.toFixed(2)+"%",
};

let prevPrices={};

// SSE Connection
const evtSource=new EventSource("/api/stream");
evtSource.onmessage=function(e){
    const data=JSON.parse(e.data);
    renderTicker(data.prices);
    renderOrderFlow(data.order_flow);
    renderTrades(data.recent_trades);
    fetchDepth();
    $("#status").textContent="Live";
    $("#status").style.color="#10b981";
};
evtSource.onerror=function(){
    $("#status").textContent="Reconnecting...";
    $("#status").style.color="#f59e0b";
};

function renderTicker(prices){
    const grid=$("#ticker-grid");
    const sorted=[...prices].sort((a,b)=>b.volume_24h-a.volume_24h);

    grid.innerHTML=sorted.map(p=>{
        const sym=p.symbol.replace("usdt","").toUpperCase();
        const dir=p.direction;
        const cls=dir==="up"?"flash-up":dir==="down"?"flash-down":"";
        const chCls=p.change_24h>=0?"pos":"neg";
        return`<div class="ticker-card ${cls}" id="tk-${p.symbol}">
            <div class="ticker-sym">${sym}/USDT</div>
            <div class="ticker-price ${chCls}">${fmt.usd(p.price)}</div>
            <div class="ticker-change ${chCls}">${fmt.pct(p.change_24h)}</div>
            <div class="ticker-vol">Vol: ${fmt.vol(p.volume_24h)}</div>
        </div>`;
    }).join("");

    // Remove flash after 1s
    setTimeout(()=>{document.querySelectorAll(".flash-up,.flash-down").forEach(el=>{el.classList.remove("flash-up","flash-down");});},1000);
}

function renderOrderFlow(flow){
    const total=flow.buys+flow.sells||1;
    const buyPct=(flow.buys/total*100);
    const sellPct=100-buyPct;
    $("#flow-buy-bar").style.width=buyPct+"%";
    $("#flow-sell-bar").style.width=sellPct+"%";
    $("#flow-buy-label").textContent=`Buy: ${flow.buys} (${fmt.vol(flow.buy_volume)})`;
    $("#flow-sell-label").textContent=`Sell: ${flow.sells} (${fmt.vol(flow.sell_volume)})`;
}

function renderTrades(trades){
    const list=$("#trades-list");
    list.innerHTML=trades.map(t=>{
        const cls=t.is_buy?"pos":"neg";
        return`<div class="trade-row">
            <span class="trade-price ${cls}">${fmt.usd(t.price)}</span>
            <span class="trade-qty">${t.qty.toFixed(5)} BTC</span>
            <span class="trade-val">${fmt.vol(t.quote_qty)}</span>
        </div>`;
    }).join("");
}

let depthTimer=null;
function fetchDepth(){
    if(depthTimer)return;
    depthTimer=setTimeout(async()=>{
        try{
            const res=await fetch("/api/depth/BTCUSDT");
            const data=await res.json();
            renderDepth(data);
        }catch(e){}
        depthTimer=null;
    },5000);
}

function renderDepth(data){
    const bids=(data.bids||[]).slice(0,12);
    const asks=(data.asks||[]).slice(0,12);
    const maxQty=Math.max(...bids.map(b=>parseFloat(b[1])),...asks.map(a=>parseFloat(a[1])),0.001);

    $("#depth-bids").innerHTML=bids.map(b=>{
        const pct=(parseFloat(b[1])/maxQty*100).toFixed(0);
        return`<div class="depth-row"><div class="depth-bg" style="width:${pct}%;background:var(--green)"></div><span class="depth-price pos">${fmt.usd(parseFloat(b[0]))}</span><span class="depth-qty">${parseFloat(b[1]).toFixed(5)}</span></div>`;
    }).join("");

    $("#depth-asks").innerHTML=asks.map(a=>{
        const pct=(parseFloat(a[1])/maxQty*100).toFixed(0);
        return`<div class="depth-row"><div class="depth-bg" style="width:${pct}%;background:var(--red)"></div><span class="depth-price neg">${fmt.usd(parseFloat(a[0]))}</span><span class="depth-qty">${parseFloat(a[1]).toFixed(5)}</span></div>`;
    }).join("");
}

// Initial depth fetch
setTimeout(fetchDepth,1000);
