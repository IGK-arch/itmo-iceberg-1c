import json
import os
import sys
from datetime import datetime
from pathlib import Path
from xml.sax.saxutils import escape

ROOT = Path(__file__).resolve().parents[1]
if (ROOT.parent/'lab4-zookeeper/python-packages').exists():
    sys.path.insert(0,str(ROOT.parent/'lab4-zookeeper/python-packages'))
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER, TA_RIGHT
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.utils import ImageReader
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.pdfgen.canvas import Canvas
from reportlab.platypus import Paragraph, Table, TableStyle

def load(path):
    return json.loads((ROOT/path).read_text(encoding='utf-8'))


def n(value):
    return f'{value:,}'.replace(',','\u00a0')


def dec(value, places=1):
    return f'{value:.{places}f}'.replace('.',',')


class Report:
    def __init__(self, path):
        fonts=Path(os.environ.get('WINDIR','C:/Windows'))/'Fonts'
        for name,file in [('Body','times.ttf'),('Bold','timesbd.ttf'),('Italic','timesi.ttf'),
                          ('Sans','arial.ttf'),('Mono','consola.ttf')]:
            pdfmetrics.registerFont(TTFont(name,str(fonts/file)))
        self.w,self.height=A4
        self.x=48
        self.width=self.w-2*self.x
        self.c=Canvas(str(path),pagesize=A4,pageCompression=1)
        self.c.setTitle('Пакетная обработка больших данных. Apache Iceberg и PySpark')
        self.c.setAuthor('Карташов Игорь Олегович')
        self.no=0
        self.y=0

    def page(self,title=None):
        if self.no:
            assert self.y>=43, (self.no,self.y)
            self.c.showPage()
        self.no+=1
        self.y=self.height-53
        if title:
            self.p(title,'Bold',20,24,14)

    def p(self,markup,font='Body',size=12,leading=16,gap=9,align=0):
        style=ParagraphStyle('p',fontName=font,fontSize=size,leading=leading,alignment=align,
                             textColor=colors.HexColor('#18212b'))
        para=Paragraph(markup,style)
        _,height=para.wrap(self.width,800)
        self.y-=height
        para.drawOn(self.c,self.x,self.y)
        self.y-=gap

    def h(self,title):
        self.p(title,'Bold',14,18,6)

    def table(self,headers,rows,widths,size=10.5):
        assert abs(sum(widths)-self.width)<1
        def cell(s,bold=False):
            return Paragraph(escape(str(s)).replace('\n','<br/>'),ParagraphStyle('t',fontName='Bold' if bold else 'Body',
                             fontSize=size,leading=size+2.6,textColor=colors.HexColor('#18212b')))
        data=[[cell(s,True) for s in headers]]+[[cell(s) for s in row] for row in rows]
        tab=Table(data,colWidths=widths,hAlign='LEFT')
        tab.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),colors.HexColor('#e7edf2')),
            ('VALIGN',(0,0),(-1,-1),'MIDDLE'),('LEFTPADDING',(0,0),(-1,-1),6),
            ('RIGHTPADDING',(0,0),(-1,-1),5),('TOPPADDING',(0,0),(-1,-1),4),
            ('BOTTOMPADDING',(0,0),(-1,-1),4),('LINEBELOW',(0,0),(-1,-1),.35,colors.HexColor('#b5c1ca'))]))
        _,height=tab.wrap(self.width,1000)
        self.y-=height
        tab.drawOn(self.c,self.x,self.y)
        self.y-=12

    def shot(self,name,caption):
        image=ImageReader(str(ROOT/'evidence/screenshots'/f'{name}.png'))
        iw,ih=image.getSize()
        height=self.width*ih/iw
        self.y-=height
        self.c.drawImage(image,self.x,self.y,width=self.width,height=height)
        self.y-=6
        self.p(caption,'Italic',10.5,13,9)

    def footer(self):
        self.c.setFont('Sans',9)
        self.c.setFillColor(colors.HexColor('#485866'))
        self.c.drawCentredString(self.w/2,27,str(self.no))
