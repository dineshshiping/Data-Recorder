# Angel One recorder

Angel One के अलग server के लिए authentication, symbol mapping और SmartWebSocketV2 fallback tick-only recorder।
Production tick + 5-depth + summary + Parquet + API setup के लिए repository root से चलाएँ:

```bash
cd ~/Data-Recorder/angel
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
nano .env
chmod 600 .env
python auth.py
cd ..
sudo bash full_depth_platform/angel/install.sh --replace-old
sudo bash full_depth_platform/deploy/status.sh angel
```

Real credentials केवल `angel/.env` में रहें; chat या GitHub में कभी न भेजें।
