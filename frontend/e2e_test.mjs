import { chromium } from 'playwright';

const FRONTEND = 'http://localhost:4000';

async function main() {
  console.log('=== E2E Browser Test ===\n');
  const browser = await chromium.launch({ headless: true });
  let passed = 0, failed = 0;

  function pass(name) { passed++; console.log(`  ✅ ${name}`); }
  function fail(name, detail) { failed++; console.log(`  ❌ ${name}${detail ? ': ' + detail : ''}`); }

  try {
    const ts = Date.now();
    const credsA = { username: `e2e_a${ts}`, password: 'pass123', nickname: 'Alice' };
    const credsB = { username: `e2e_b${ts}`, password: 'pass123', nickname: 'Bob' };

    const ctx1 = await browser.newContext();
    const ctx2 = await browser.newContext();
    const p1 = await ctx1.newPage();
    const p2 = await ctx2.newPage();

    // ======== 1. Register & Login Alice ========
    console.log('--- Register & Login Alice ---');
    await p1.goto(FRONTEND, { waitUntil: 'networkidle' });
    await p1.waitForTimeout(500);
    await p1.click('text=注册');
    await p1.waitForTimeout(300);
    await p1.fill('#reg-username', credsA.username);
    await p1.fill('#reg-password', credsA.password);
    await p1.fill('#reg-nickname', credsA.nickname);
    await p1.click('button:has-text("注册")');
    await p1.waitForTimeout(1000);

    // Auto-switched to login tab - just fill password and login
    await p1.fill('#login-password', credsA.password);
    await p1.click('button:has-text("登录")');
    await p1.waitForTimeout(2000);

    if (await p1.isVisible('#chat-page')) pass('Alice logged in');
    else fail('Alice login');

    // ======== 2. Register & Login Bob ========
    console.log('\n--- Register & Login Bob ---');
    await p2.goto(FRONTEND, { waitUntil: 'networkidle' });
    await p2.waitForTimeout(500);
    await p2.click('text=注册');
    await p2.waitForTimeout(300);
    await p2.fill('#reg-username', credsB.username);
    await p2.fill('#reg-password', credsB.password);
    await p2.fill('#reg-nickname', credsB.nickname);
    await p2.click('button:has-text("注册")');
    await p1.waitForTimeout(1000);

    await p2.fill('#login-password', credsB.password);
    await p2.click('button:has-text("登录")');
    await p2.waitForTimeout(2000);

    if (await p2.isVisible('#chat-page')) pass('Bob logged in');
    else fail('Bob login');

    // ======== 3. Get IDs ========
    const info1 = await p1.textContent('#user-info');
    const info2 = await p2.textContent('#user-info');
    const bobId = info2 ? (info2.match(/ID:\s*(\d+)/) || [])[1] : null;
    const aliceId = info1 ? (info1.match(/ID:\s*(\d+)/) || [])[1] : null;
    if (bobId && aliceId) pass(`IDs: A=${aliceId}, B=${bobId}`);
    else fail('Get IDs');

    // ======== 4. Wait for WS ========
    console.log('\n--- WebSocket ---');
    await p1.waitForTimeout(2000);
    const s1 = await p1.textContent('#status-bar');
    const s2 = await p2.textContent('#status-bar');
    if (s1 && s1.includes('已连接')) pass('Alice WS');
    else fail('Alice WS', s1);
    if (s2 && s2.includes('已连接')) pass('Bob WS');
    else fail('Bob WS', s2);

    // ======== 5. Alice starts chat with Bob via page.evaluate ========
    if (aliceId && bobId) {
      console.log('\n--- Alice sends message ---');

      // Use page.evaluate to directly call startConv with Bob's ID
      await p1.evaluate((id) => {
        // Manually set up conversation cache and start conversation
        const name = id.slice(-6);
        if (!window.userListCache) window.userListCache = {};
        window.userListCache[id] = name;
        // Trigger startConv function - we need to expose it to window
        const convId = [state.userId, id].sort().join(':');
        if (!convCache[convId]) {
          convCache[convId] = { convId, participants: convId.split(':'), preview: '' };
        }
        updateConvList();
        // Find the conversation item and click it
        const items = document.querySelectorAll('.conv-item');
        // If no items yet, we need to create one
        if (items.length === 0) {
          // Re-run the full startConv logic
          const userId = state.userId;
          const targetId = id;
          const targetName = name;
          const cId = [userId, targetId].sort().join(':');
          convCache[cId] = { convId: cId, participants: cId.split(':'), preview: '' };
          updateConvList();
        }
        // Click the first conv item
        setTimeout(() => {
          const convItem = document.querySelector('.conv-item');
          if (convItem) convItem.click();
        }, 200);
      }, bobId);
      await p1.waitForTimeout(2000);

      // Send message
      const msgContent = 'Hello from Alice! ' + Date.now();
      const inputVisible = await p1.isVisible('#msg-input');
      if (inputVisible) {
        await p1.fill('#msg-input', msgContent);
        await p1.click('button:has-text("发送")');
        await p1.waitForTimeout(2000);

        // Check Alice sent
        const bubbles1 = await p1.$$eval('.msg-bubble', els => els.map(e => e.textContent));
        if (bubbles1.some(t => t.includes('Hello from Alice'))) pass('Alice message sent');
        else {
          await p1.screenshot({ path: '/tmp/pw_send_fail.png' });
          fail('Send message');
        }

        // ======== 6. Bob receives ========
        await p2.waitForTimeout(500);

        // Bob opens Alice's conversation
        await p2.evaluate((id) => {
          if (!window.userListCache) window.userListCache = {};
          window.userListCache[id] = id.slice(-6);
          const userId = state.userId;
          const cId = [userId, id].sort().join(':');
          convCache[cId] = { convId: cId, participants: cId.split(':'), preview: '' };
          updateConvList();
          setTimeout(() => {
            const convItem = document.querySelector('.conv-item');
            if (convItem) convItem.click();
          }, 200);
        }, aliceId);
        await p2.waitForTimeout(3000);

        const bubbles2 = await p2.$$eval('.msg-bubble', els => els.map(e => e.textContent));
        if (bubbles2.some(t => t.includes('Hello from Alice'))) pass('Bob received message');
        else {
          const convText = await p2.textContent('#conv-list');
          const bubbles = await p2.$$eval('.msg-bubble', els => els.length);
          fail(`Bob not received (bubbles:${bubbles})`, convText?.substring(0, 100));
        }
      } else {
        fail('Input area not visible');
        await p1.screenshot({ path: '/tmp/pw_no_input.png' });
      }
    }

    await ctx1.close();
    await ctx2.close();

  } catch (error) {
    console.error('\n  Error:', error.message);
    failed++;
  }

  await browser.close();
  console.log(`\n=== Results: ${passed} passed, ${failed} failed ===`);
  process.exit(failed > 0 ? 1 : 0);
}

main();
