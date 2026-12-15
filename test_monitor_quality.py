import unittest
from unittest.mock import MagicMock,patch
import naver_lodging_monitor as m
import monitor_quality as q
from collections import Counter
class TestQuality(unittest.TestCase):
    def test_article(self):
        html='<div>가짜 30억</div><div class="se-main-container"><p>호텔 &amp; 펜션</p><div>보증금 <span>2억</span></div><script>가짜</script></div><div>중개사 50억</div>'
        self.assertEqual(q.article_text(html),'호텔 & 펜션\n보증금 2억')
        self.assertFalse(q.article_text('no content'))
    def test_excerpt(self):
        for n in (700,4000):
            s=q.excerpt('광고시작'+'가'*5000+'대지 170평'+'나'*5000+'끝부분',n)
            self.assertTrue(len(s)<=n and '광고시작' in s and '대지 170평' in s and '끝부분' in s)
    def test_validation(self):
        for v in ([],{},dict(매물여부='보류'),dict(매물여부='매물',시도={})):
            with self.assertRaises(ValueError):q.validate(v)
        self.assertIn('거래금액 원문 숫자 확인',q.problems({'거래금액':'20억'},'2억'))
        self.assertFalse(q.problems({'거래금액':'보증금 2억','읍면동':'교동'},'교동 2억'))
    def test_change(self):
        ws,log=MagicMock(),MagicMock()
        with patch.object(q,'sheet',side_effect=[(ws,[['u','old','xx']]),(log,[])]):
            ws.row_count=1000
            q.save_quality(None,'today',{'u','new'},{'u':'yy','new':'xx'},[],Counter())
            log.append_rows.assert_called_once_with([['today','u','제목·요약 변경 확인','yy']],value_input_option='RAW')
    def test_flow(self):
        import feedparser
        link='https://blog.naver.com/example/123456789'
        rss=feedparser.FeedParserDict(entries=[dict(link=link,title='호텔 매매',summary='교동 10억')])
        ss,card,gate=MagicMock(),MagicMock(),MagicMock()
        card.col_values.return_value=['링크']
        info=dict(매물여부='매물',거래금액='10억',읍면동='교동')
        mock=dict(get_openai=MagicMock(),get_client=MagicMock(),load_blogs=lambda s:['example'],setup_card_tab=lambda s:(card,[]),setup_gate_tab=lambda s:(gate,set()),fetch_feed=lambda b:rss,fetch_post_body=lambda b,n:'',gpt_gate=lambda *a:info,gpt_extract=lambda *a:info,prune_gate_tab=lambda t:0,recompute_dup_groups=lambda w:0,save_quality=MagicMock())
        with patch.multiple(m,**mock),patch.object(m.time,'sleep'):
            m.main()
            row=card.append_rows.call_args.args[0][0]
            self.assertEqual((len(row),row[8],row[12]),(20,'10억',link))
            card.col_values.return_value=['링크',link]
            m.main()
            self.assertEqual(card.append_rows.call_count,1)
