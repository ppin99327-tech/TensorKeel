import unittest
from inference import VLLMBackend
from broker import Broker,Tenant,BrokerError
class Test(unittest.TestCase):
    def test_actual_interface_contract(self):
        seen=[]
        def call(body):
            seen.append(body)
            return {"choices":[{"text":str(body["prompt"]),"finish_reason":"stop"}],"usage":{"completion_tokens":1}}
        b=VLLMBackend("fixed-model","unused",1024,128,tokenize=lambda x:list(map(ord,x)),transport=call)
        broker=Broker(":memory:",{"team-a":Tenant(1,10,10000000,10000000,100),"team-b":Tenant(1,10,10000000,10000000,100)},b)
        try:
            a=broker.submit("team-a",{"op":"generate","prompt":"a","max_tokens":4},"1");z=broker.submit("team-b",{"op":"generate","prompt":"b","max_tokens":4},"1");self.assertEqual(broker.run_once(),2)
            self.assertEqual(broker.get("team-a",a)["result"]["text"],"[97]");self.assertEqual(broker.get("team-b",z)["result"]["text"],"[98]")
            self.assertTrue(all(v["model"]=="fixed-model" for v in seen))
        finally:broker.destroy()
    def test_reject_context(self):
        b=VLLMBackend("m","unused",1024,128,tokenize=lambda x:list(map(ord,x)),transport=lambda _: {})
        with self.assertRaises(BrokerError):b.describe({"op":"generate","prompt":"x"*128,"max_tokens":1})
if __name__=="__main__":unittest.main()
