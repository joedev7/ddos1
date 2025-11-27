import asyncio
import aiohttp
import time
import random
import json
from datetime import datetime
import logging
import threading
from typing import List, Dict

print("✅ تم تحميل المكتبات بنجاح!")

class UltimateLoadTester:
    def __init__(self, base_url: str, company_name: str = "مسواك"):
        self.base_url = base_url
        self.company_name = company_name
        self.results = []
        self.proxies = []
        
        # إحصائيات
        self.stats = {
            'total_requests': 0,
            'successful_requests': 0,
            'failed_requests': 0,
            'start_time': None,
            'end_time': None
        }
        
        self.setup_logging()
        print(f"✅ تم تهيئة الأداة لشركة {company_name}")

    def setup_logging(self):
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(levelname)s - %(message)s'
        )
        self.logger = logging.getLogger("LoadTester")

    def generate_proxies(self, count: int = 1000):
        """إنشاء بروكسات وهمية"""
        print(f"🔄 جاري إنشاء {count} بروكسي...")
        for i in range(count):
            ip = f"{random.randint(1,255)}.{random.randint(1,255)}.{random.randint(1,255)}.{random.randint(1,255)}"
            port = random.randint(8000, 65535)
            self.proxies.append(f"http://{ip}:{port}")
        print(f"✅ تم إنشاء {len(self.proxies)} بروكسي")

    def get_random_user_agent(self):
        user_agents = [
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36",
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:89.0) Gecko/20100101 Firefox/89.0"
        ]
        return random.choice(user_agents)

    async def send_safe_request(self, session, endpoint: str):
        """إرسال طلب آمن"""
        try:
            headers = {
                'User-Agent': self.get_random_user_agent(),
                'Content-Type': 'application/json'
            }
            
            payload = {
                'test': True,
                'timestamp': datetime.now().isoformat(),
                'company': self.company_name
            }

            start_time = time.time()
            
            async with session.post(
                f"{self.base_url}{endpoint}",
                json=payload,
                headers=headers,
                timeout=30
            ) as response:
                
                response_time = time.time() - start_time
                
                return {
                    'status': response.status,
                    'response_time': response_time,
                    'endpoint': endpoint,
                    'timestamp': datetime.now().isoformat(),
                    'error': None
                }
                
        except Exception as e:
            return {
                'status': 'error',
                'response_time': 0,
                'endpoint': endpoint,
                'timestamp': datetime.now().isoformat(),
                'error': str(e)
            }

    async def run_test_session(self, session, session_id: int, endpoints: List[Dict]):
        """تشغيل جلسة اختبار"""
        print(f"🚀 بدء الجلسة {session_id}")
        
        for i in range(5):  # 5 طلبات لكل جلسة
            for endpoint in endpoints:
                result = await self.send_safe_request(session, endpoint['path'])
                self.results.append(result)
                self.stats['total_requests'] += 1
                
                if result['status'] not in ['error', None] and result['status'] < 500:
                    self.stats['successful_requests'] += 1
                    print(f"✅ طلب ناجح #{self.stats['total_requests']} - الجلسة {session_id}")
                else:
                    self.stats['failed_requests'] += 1
                    print(f"❌ طلب فاشل #{self.stats['total_requests']} - الجلسة {session_id}")
                
                # تأخير بين الطلبات
                await asyncio.sleep(random.uniform(0.5, 2.0))

    async def run_load_test(self, endpoints: List[Dict], concurrent_sessions: int = 10, test_duration: int = 60):
        """تشغيل اختبار الضغط الرئيسي"""
        
        print(f"🎯 بدء اختبار الضغط")
        print(f"📊 الجلسات: {concurrent_sessions}")
        print(f"⏰ المدة: {test_duration} ثانية")
        
        self.stats['start_time'] = datetime.now()
        
        # التأكد من وجود بروكسات
        if not self.proxies:
            self.generate_proxies(100)
        
        async with aiohttp.ClientSession() as session:
            tasks = []
            
            # إنشاء المهام
            for i in range(concurrent_sessions):
                task = self.run_test_session(session, i, endpoints)
                tasks.append(task)
            
            # تشغيل جميع المهام مع تحديد المدة
            try:
                await asyncio.wait_for(
                    asyncio.gather(*tasks),
                    timeout=test_duration
                )
            except asyncio.TimeoutError:
                print("⏰ انتهى الوقت المحدد للاختبار")
        
        self.stats['end_time'] = datetime.now()
        self.generate_report()

    def generate_report(self):
        """توليد تقرير النتائج"""
        print("\n" + "="*50)
        print("📊 تقرير اختبار الضغط - شركة مسواك")
        print("="*50)
        
        total_time = (self.stats['end_time'] - self.stats['start_time']).total_seconds()
        
        print(f"🏢 الشركة: {self.company_name}")
        print(f"⏰ مدة الاختبار: {total_time:.2f} ثانية")
        print(f"📨 إجمالي الطلبات: {self.stats['total_requests']}")
        print(f"✅ الطلبات الناجحة: {self.stats['successful_requests']}")
        print(f"❌ الطلبات الفاشلة: {self.stats['failed_requests']}")
        
        if self.stats['total_requests'] > 0:
            success_rate = (self.stats['successful_requests'] / self.stats['total_requests']) * 100
            print(f"📈 معدل النجاح: {success_rate:.2f}%")
            
            # حساب متوسط وقت الاستجابة للطلبات الناجحة
            successful_times = [r['response_time'] for r in self.results if r.get('status') and r['status'] < 500]
            if successful_times:
                avg_time = sum(successful_times) / len(successful_times)
                print(f"⚡ متوسط وقت الاستجابة: {avg_time:.3f} ثانية")
        
        # حفظ النتائج
        self.save_results()

    def save_results(self):
        """حفظ النتائج في ملف"""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"load_test_results_{timestamp}.json"
        
        report_data = {
            'company': self.company_name,
            'statistics': self.stats,
            'results': self.results
        }
        
        with open(filename, 'w', encoding='utf-8') as f:
            json.dump(report_data, f, indent=4, ensure_ascii=False)
        
        print(f"💾 تم حفظ النتائج في: {filename}")

def main():
    """الدالة الرئيسية للتشغيل"""
    print("🚀 أداة اختبار الضغط المتقدمة - شركة مسواك")
    print("=" * 50)
    
    # إعدادات افتراضية - موقع تجريبي للاختبار
    base_url = "https://httpbin.org"  # موقع آمن للاختبار
    company_name = "مسواك"
    
    # نقاط النهاية الافتراضية
    endpoints = [
        {'path': '/post'},
        {'path': '/get'},
        {'path': '/json'}
    ]
    
    print(f"🎯 جاري الاختبار على: {base_url}")
    print(f"🏢 اسم الشركة: {company_name}")
    
    # إنشاء الأداة
    tester = UltimateLoadTester(base_url, company_name)
    
    # تشغيل الاختبار
    print("\n🔥 جاري بدء الاختبار...")
    
    try:
        # استخدام asyncio للتشغيل
        asyncio.run(
            tester.run_load_test(
                endpoints=endpoints,
                concurrent_sessions=3,  # جلسات متزامنة
                test_duration=30  # 30 ثانية
            )
        )
    except KeyboardInterrupt:
        print("\n⏹️ تم إيقاف الاختبار بواسطة المستخدم")
    except Exception as e:
        print(f"❌ حدث خطأ: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    print("🔧 بدء تشغيل البرنامج...")
    main()
    print("✅ انتهى التشغيل بنجاح!")