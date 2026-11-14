from pathlib import Path
from PIL import Image, ImageDraw, ImageFont
import math

OUT = Path(__file__).with_name('data_flow.png')
W, H = 1700, 1000
im = Image.new('RGB', (W,H), '#f8fafc')
d = ImageDraw.Draw(im)
font_regular = r'C:\Windows\Fonts\arial.ttf'
font_bold = r'C:\Windows\Fonts\arialbd.ttf'
def f(size,bold=False):
    try: return ImageFont.truetype(font_bold if bold else font_regular,size)
    except OSError: return ImageFont.load_default()

def text_center(x,y,lines,ft,color):
    lines=lines.split('\n')
    hs=[d.textbbox((0,0),s,font=ft)[3]-d.textbbox((0,0),s,font=ft)[1] for s in lines]
    yy=y-(sum(hs)+(len(hs)-1)*5)/2
    for s,hh in zip(lines,hs):
        d.text((x,yy),s,font=ft,fill=color,anchor='ma')
        yy+=hh+5

def node(x,y,w,h,title,sub,color):
    d.rounded_rectangle((x,y,x+w,y+h),radius=18,fill='#ffffff',outline=color,width=3)
    text_center(x+w/2,y+h*.40,title,f(20,True),'#1d2a3a')
    if sub: text_center(x+w/2,y+h*.74,sub,f(16),'#42566c')
    return (x,y,w,h)

def connect(points,label=None,label_at=None,dashed=False):
    color='#526273' if not dashed else '#6683a1'
    for a,b in zip(points,points[1:]):
        if dashed:
            dx,dy=b[0]-a[0],b[1]-a[1]; length=(dx*dx+dy*dy)**.5
            if not length: continue
            ux,uy=dx/length,dy/length; p=0
            while p < length-12:
                q=min(p+10,length-12)
                d.line((a[0]+ux*p,a[1]+uy*p,a[0]+ux*q,a[1]+uy*q),fill=color,width=3)
                p+=16
        else: d.line((a[0],a[1],b[0],b[1]),fill=color,width=3)
    p0,p1=points[-2],points[-1]
    ang=math.atan2(p1[1]-p0[1],p1[0]-p0[0]); size=15
    p2=(p1[0]-size*math.cos(ang-.5),p1[1]-size*math.sin(ang-.5))
    p3=(p1[0]-size*math.cos(ang+.5),p1[1]-size*math.sin(ang+.5))
    d.polygon((p1,p2,p3),fill=color)
    if label:
        x,y=label_at or ((p0[0]+p1[0])/2,(p0[1]+p1[1])/2-15)
        box=d.textbbox((0,0),label,font=f(14)); tw,th=box[2]-box[0],box[3]-box[1]
        d.rounded_rectangle((x-tw/2-7,y-th/2-4,x+tw/2+7,y+th/2+4),radius=6,fill='#f8fafc')
        d.text((x,y),label,font=f(14),fill=color,anchor='mm')

# Header
text_center(W/2,48,'LUỒNG XỬ LÝ DỮ LIỆU TAXI VÀNG NYC',f(31,True),'#17243a')
text_center(W/2,88,'Từ 129 file tháng đến phân tích và dự báo 36 tháng',f(18),'#526273')

# Stage labels
d.text((50,130),'NGUỒN TLC',font=f(17,True),fill='#2457a7')
d.text((410,130),'ETL · SPARK LOCAL[*] TRÊN MỘT NODE',font=f(17,True),fill='#23714d')
d.text((1130,130),'CHECKPOINT VÀ MASTER',font=f(17,True),fill='#9b6911')
d.text((410,600),'PHÂN TÍCH, DỰ BÁO VÀ BÁO CÁO',font=f(17,True),fill='#6845a5')

# Main path, first row
source=node(50,180,260,115,'NYC TLC Yellow Taxi','129 Parquet tháng\n2016-01 đến 2026-09','#2457a7')
download=node(410,180,280,115,'Tải và chuẩn hóa','SSD Colab · 9 cột canonical','#23714d')
filters=node(770,180,280,115,'Lọc tháng và Tầng A/B','Cache dữ liệu tháng','#23714d')
aggregate=node(1130,180,280,115,'Tổng hợp theo tháng','Sums & Counts','#23714d')
checkpoint=node(1130,420,280,110,'Checkpoint JSON','theo tháng trên Drive','#b17916')
master=node(770,420,280,110,'Master time series','129 tháng','#b17916')
ui=node(410,420,280,110,'Spark UI qua Ngrok','DAG · Stages · Shuffle · Memory','#6683a1')

# Analytics branch
zone_lookup=node(50,680,260,100,'taxi_zone_lookup.csv','265 zones','#2457a7')
top_zone=node(410,680,280,110,'Top 10 pickup zone','Broadcast join','#6845a5')
business=node(770,680,280,110,'Phân tích nghiệp vụ','24 giờ · tip thẻ · revenue/trip','#6845a5')
backtest=node(1130,680,280,110,'Backtest','36 tháng · chọn theo MAPE','#6845a5')
forecast=node(1130,850,280,100,'Dự báo tương lai','36 tháng · CI 95%','#6845a5')
report=node(770,850,280,100,'Báo cáo nghiệm thu','7 biểu đồ · nguồn · giới hạn','#6845a5')

# Main flow connectors
connect([(310,237),(410,237)])
connect([(690,237),(770,237)])
connect([(1050,237),(1130,237)])
connect([(1270,295),(1270,420)],'Sums & Counts',(1380,350))
connect([(1130,475),(1050,475)])
# Filter evidence line
connect([(690,475),(730,475),(730,330),(910,330),(910,295)],'evidence',(760,350),True)
# Master branches to analysis outputs
connect([(770,475),(720,520),(650,585),(550,680)])
connect([(910,530),(910,680)])
connect([(1050,475),(1090,520),(1090,625),(1270,680)])
# Zone lookup branch
connect([(310,730),(410,730)])
# Output paths
connect([(1270,790),(1270,850)])
connect([(1130,900),(1050,900)])
connect([(690,735),(725,780),(770,850)])
connect([(910,790),(910,850)])

# Small explanatory note
text_center(800,980,'Nguồn TLC công khai · xử lý batch theo tháng · dữ liệu thô nằm trên SSD tạm · checkpoint lưu bền vững trên Drive',f(14),'#526273')
im.save(OUT,optimize=True)
print(OUT.resolve(),im.size,OUT.stat().st_size)
