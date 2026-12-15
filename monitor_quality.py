"""Field extraction and RSS change detection. Cards stay in the existing 20-column format."""
from html.parser import HTMLParser
import re,hashlib,json
from collections import Counter

class Article(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.level=0
        self.closed=False
        self.skip=0
        self.text=[]
    def handle_starttag(self,tag,attrs):
        if self.closed:return
        if not self.level:
            attr=dict(attrs)
            if tag!='div' or ('se-main-container' not in (attr.get('class') or '').split()
                    and attr.get('id') not in ('postViewArea','post-view','post_ct')):return
        if tag=='div':self.level+=1
        if tag in ('script','style','noscript'):self.skip+=1
        if tag in ('p','br','tr','li'):self.text.append('\n')
        if tag in ('td','th'):self.text.append(' ')
    def handle_endtag(self,tag):
        if not self.level:return
        if tag in ('p','li','tr','div'):self.text.append('\n')
        if tag in ('script','style','noscript'):self.skip=max(0,self.skip-1)
        if tag=='div':
            self.level-=1
            self.closed=not self.level
    def handle_data(self,data):
        if self.level and not self.skip:self.text.append(data)

def article_text(html):
    p=Article()
    p.feed(html)
    return '\n'.join(v for row in ''.join(p.text).splitlines() if (v:=' '.join(row.split())))

SPEC=re.compile(r'매매가|매도가|권리금|임대료|월세|보증금|대지|면적|객실|사용승인|준공|건축물|매출|순수익|소재지|위반|지상|지하|\d+\s*(?:억|만원|만 원|평|㎡|실)')
def excerpt(body,limit):
    text=(body or '').strip()
    if len(text)<=limit:return text
    first=limit*4//10
    last=limit*3//10
    chunks=[]
    for m in SPEC.finditer(text,first,len(text)-last):
        s=max(first,m.start()-32)
        e=min(len(text)-last,m.end()+60)
        if chunks and chunks[-1][1]>=s:chunks[-1][1]=e
        else:chunks.append([s,e])
    mid=' … '.join(text[a:b] for a,b in chunks) or text[first:-last]
    return text[:first]+' … '+mid[:limit-first-last-6]+' … '+text[-last:]

def validate(data):
    if not isinstance(data,dict) or str(data.get('매물여부','')).strip() not in ('매물','비매물'):
        raise ValueError("매물 판정 형식 확인 필요")
    if any(not isinstance(v,(str,int,float,type(None))) for v in data.values()):
        raise ValueError('중첩 추출값')
    return {k:str(v).strip() if v is not None else '' for k,v in data.items()}

def problems(info,text):
    flags=[]
    price=info.get("거래금액","")
    src=text.replace(',','')
    if not price:flags.append('거래금액 없음')
    elif not re.search('억|만원|만|천|백|원',price):flags.append('거래금액 단위')
    for key in ('거래금액','객실수','연면적','대지면적','매출'):
        values=re.findall(r'\d+(?:\.\d+)?', info.get(key,'').replace(',',''))
        if any(not re.search(r'(?<!\d)'+re.escape(v)+r'(?!\d)',src) for v in values):
            flags.append(key+' 원문 숫자 확인')
    if not info.get('읍면동'):flags.append('읍면동 없음')
    return flags

def signature(title,summary):
    return hashlib.sha256(' '.join((title+'\n'+summary).split()).encode()).hexdigest()[:32]

def sheet(ss,name,header):
    import gspread
    try:ws=ss.worksheet(name)
    except gspread.WorksheetNotFound:
        ws=ss.add_worksheet(title=name,rows=1000,cols=len(header))
        ws.append_row(header,value_input_option='RAW')
    data=ws.get_all_values()
    if not data or data[0]!=header:raise ValueError('검토 시트 헤더 확인')
    return ws,data[1:]

def save_quality(ss,today,known,signatures,notes,stats):
    # Versioned RSS fingerprints. First observation is a baseline. Never overwrite a card.
    ws,rows=sheet(ss,'감시_글기준',['링크','최종관측','지문'])
    prev={r[0]:r[2] for r in rows if len(r)==3}
    updated={r[0]:r[1:3] for r in rows if len(r)==3 and r[0] in known}
    for link,sig in signatures.items():
        if link not in known:continue
        if link in prev and prev[link]!=sig:
            notes.append([today,link,'제목·요약 변경 확인',sig])
        updated[link]=[today,sig]
    if notes:
        log,hist=sheet(ss,'감시_검토',['감지일','링크','사유','지문'])
        seen={tuple(r[1:]) for r in hist}
        fresh=[r for r in notes if tuple(r[1:]) not in seen]
        if fresh:log.append_rows(fresh,value_input_option='RAW')
    if updated:
        data=[[k,*v] for k,v in updated.items()]
        if len(data)+1>ws.row_count:ws.add_rows(len(data)+100-ws.row_count)
        ws.batch_update([{'range':'A2:C'+str(len(data)+1),'values':data}],value_input_option='RAW')
    stats['review']=len(notes)
    stats['changes']=sum(r[2]=='제목·요약 변경 확인' for r in notes)
    print('quality',json.dumps(dict(stats),sort_keys=True))
