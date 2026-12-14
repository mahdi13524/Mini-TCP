# راهنمای Mini-TCP Network Command Center

## اجرا در ویندوز

1. ZIP را در یک پوشهٔ جدید استخراج کنید.
2. در VS Code از مسیر **File → Open Folder** پوشهٔ `MiniTCP-ULTIMATE-V3` را باز کنید؛ باید `lab.py`، `sender.py` و پوشهٔ `minitcp` در ریشه دیده شوند.
3. در ترمینال VS Code اجرا کنید:

```cmd
python lab.py
```

یا روی `START_LAB.bat` دوبار کلیک کنید. آدرس محلی در ترمینال چاپ و مرورگر باز می‌شود.

> برای آزمایشگاه گرافیکی، Receiver جداگانه را اجرا نکنید. خود آزمایشگاه یک UDP Receiver موقت روی پورت آزاد ایجاد می‌کند. این دو پنل مستقل، لاگ‌های دو Endpoint واقعی UDP را در یک داشبورد نمایش می‌دهند؛ آن‌ها دو پنجرهٔ جداگانهٔ Windows CMD نیستند.

## مشاهدهٔ ارتباط واقعی Sender و Receiver

1. تب **02 / Packet Journey** را انتخاب کنید.
2. حالت **Go-Back-N** را انتخاب کنید و روی **Start journey** بزنید.
3. رویدادهای مسیر را از منوی فیلتر روی **All packets & events** بگذارید.
4. پایین صفحه دو کنسول مستقل را می‌بینید:
   - **Sender Console:** ارسال SYN/DATA/FIN، ACK دریافتی، Retransmission، Timeout و تصمیم‌های فرستنده.
   - **Receiver Console:** دیتاگرام‌های ورودی، پاسخ‌های SYN-ACK/ACK، رد Checksum خراب، پردازش داده و ذخیرهٔ فایل.
5. پورت‌های واقعی UDP در سربرگ هر کنسول نمایش داده می‌شوند؛ هر دو روی `127.0.0.1` هستند اما پورت مبدأ و مقصدشان متفاوت است.
6. با انتخاب هر رویداد از فهرست، فیلدهای قابل مشاهده در **Packet Inspector** به‌روزرسانی می‌شوند: Flags، Sequence و ACK نسبی و خام ۳۲ بیتی، Receive Window، Checksum، اندازهٔ Header و پیش‌نمایش Payload.
7. برای نگهداری شواهد، روی **Export session report** بزنید. یک فایل JSON شامل تنظیمات آزمایش، Endpointها، نتیجه، لاگ دو سمت و رویدادهای بسته‌ها ذخیره می‌شود.

## نکته دربارهٔ تفسیر رویدادها

- `DATA_TX` یعنی تلاش ارسال DATA از سمت Sender وارد کانال شده است؛ به‌تنهایی اثبات رسیدن بسته نیست.
- `RECEIVER_RX` یعنی Receiver دیتاگرام را دریافت و Checksum آن را decode کرده است؛ ممکن است به علت خارج‌ازترتیب بودن در GBN پذیرفته نشود.
- `RECEIVER_TX` یعنی پاسخ Receiver در صف ارسال UDP قرار گرفته است؛ مقدار تأخیر صف نیز ثبت می‌شود.
- `RX` یعنی Sender پاسخ را از سوکت UDP دریافت و decode کرده است.
- `DROP` یعنی کانال آزمایشی بسته را پیش از ارسال به سوکت Receiver حذف کرده است.
- `RECEIVER_REJECT` یعنی Receiver بستهٔ خراب را به علت Checksum رد کرده است.

## اجرای آزمون‌ها

```cmd
python verify_ultimate.py
python -m unittest -v
```

آزمون Ultimate علاوه بر انتقال واقعی، وجود دو کنسول، تفاوت پورت‌های Endpointها، دریافت DATA/ACK و ثبت رویداد ذخیرهٔ فایل در Receiver را نیز بررسی می‌کند.


## V4 — رابط دوزبانه / Bilingual interface

در بالای آزمایشگاه، داشبورد زنده و بازپخش، گزینه فارسی / English را انتخاب کنید. تغییر زبان بدون بارگذاری مجدد و بدون توقف انتقال انجام می‌شود. انتخاب زبان در مرورگر ذخیره می‌شود (در صورت پشتیبانی مرورگر از localStorage). کدهای پروتکل، داده‌های خام، خروجی JSON و خروجی ترمینال به انگلیسی باقی می‌مانند. رابط برای فارسی راست‌چین است؛ فونت از فونت‌های نصب‌شده سیستم انتخاب می‌شود.

Choose فارسی or English at the top of the lab, live monitor, or replay. Language switching does not restart a transfer. Protocol identifiers, raw data, exported JSON, and terminal outputs remain unchanged.
