#!/bin/bash
# Bot + watcher একসাথে, কোনোটা বন্ধ হলে নিজে নিজে আবার চালু হবে।
# 340 মিনিট পর নিজে থামবে, পরের schedule run আবার চালু করবে (একটাই instance)।
END=$((SECONDS + 340*60))
while [ $SECONDS -lt $END ]; do
  python3 -u sms_watcher.py &
  WATCHER=$!
  python3 -u devstore_bot.py &
  BOT=$!
  wait -n $WATCHER $BOT
  echo "একটা প্রসেস বন্ধ হয়েছে, ৫ সেকেন্ডে আবার চালু হচ্ছে..."
  kill $WATCHER $BOT 2>/dev/null
  wait $WATCHER $BOT 2>/dev/null
  sleep 5
done
echo "সময় শেষ, পরের run-এ আবার চালু হবে।"
