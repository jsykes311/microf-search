"""Opt-in browser smoke test; isolated loopback, synthetic data and mocked mail."""
import os
import socket
import tempfile
import threading
import time
from unittest.mock import AsyncMock, patch

import uvicorn
from fastapi import FastAPI
from playwright.sync_api import expect, sync_playwright

from customer_comms_ui import install_customer_comms


def main():
    app = FastAPI()
    install_customer_comms(app, lambda _: "editor@example.test", True)
    with tempfile.TemporaryDirectory() as directory, socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        origin = f"http://127.0.0.1:{sock.getsockname()[1]}"
        settings = {
            "CUSTOMER_COMMS_ENABLED": "1", "RENDER_SERVICE_ID": "synthetic",
            "CUSTOMER_COMMS_SERVICE_ID": "synthetic", "CUSTOMER_COMMS_DATA_DIR": directory,
            "RENDER_EXTERNAL_URL": origin, "CUSTOMER_COMMS_ALLOWLIST": "editor@example.test",
            "CUSTOMER_COMMS_SENDER": "sender@example.test", "SENDGRID_API_KEY": "synthetic",
            "CUSTOMER_COMMS_INTERNAL_TEST_ENABLED": "1", "CUSTOMER_COMMS_TEST_ALLOWLIST": "tester@microf.com",
        }
        transport = AsyncMock(return_value=(202, 0))
        with patch.dict(os.environ, settings, clear=True), patch("customer_comms_workflow.submit", transport):
            server = uvicorn.Server(uvicorn.Config(app, log_level="critical", access_log=False))
            thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
            thread.start()
            try:
                for _ in range(200):
                    if server.started:
                        break
                    if not thread.is_alive():
                        raise AssertionError("Isolated test server stopped")
                    time.sleep(.025)
                assert server.started
                with sync_playwright() as playwright:
                    browser = playwright.chromium.launch(
                        executable_path="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
                        args=["--disable-background-networking"])
                    page = browser.new_page()
                    page.route("**/*", lambda route: route.continue_()
                               if route.request.url.startswith(origin + "/") else route.abort())
                    page.on("dialog", lambda dialog: dialog.accept())
                    page.goto(origin + "/customer-communications")
                    status = page.locator("#workflow-status")
                    expect(status).to_have_text("Workspace loaded.")
                    page.locator("#subject").fill("Synthetic notice")
                    page.get_by_role("button", name="Insert starter layout").click()
                    expect(page.frame_locator("#preview").get_by_role("heading")).to_have_text("Your headline")
                    page.get_by_role("button", name="Plain text", exact=True).click()
                    page.get_by_role("button", name="Generate from HTML").click()
                    expect(page.locator("#text")).not_to_have_value("")
                    page.locator("#save-draft").click()
                    expect(status).to_have_text("Draft saved.")
                    page.reload()
                    expect(page.locator("#subject")).to_have_value("Synthetic notice")
                    page.locator("#csv").set_input_files({"name": "synthetic.csv", "mimeType": "text/csv",
                        "buffer": b"Email,Account,Opt,Type\na@example.test,1,N,A\nshared@example.test,2,N,A\nshared@example.test,3,Y,B\n"})
                    for key, value in {"email":"Email","account":"Account","opt_out":"Opt","privacy_type":"Type"}.items():
                        page.locator("#map-" + key).fill(value)
                    page.locator("#opt-in").fill("N")
                    page.locator("#opt-out").fill("Y")
                    page.locator("#import-audience").click()
                    expect(page.locator("#audience-summary")).to_contain_text('"conflicted_addresses": 1')
                    page.locator("#hold-duplicates").click()
                    page.locator("#privacy-kind").select_option("A")
                    page.locator("#assign-content").click()
                    page.locator("#no-attachments").check()
                    page.locator("#stage").click()
                    expect(page.locator("#review-summary")).to_contain_text("Recipients: 1")
                    page.get_by_text("3. Internal test and explicit approval").click()
                    page.locator("#test-recipient").fill("tester@microf.com")
                    page.locator("#internal-test").click()
                    expect(status).to_contain_text("Internal test: accepted")
                    page.locator("#approve-confirm").check()
                    page.locator("#approve").click()
                    expect(page.locator("#dispatch-progress")).to_contain_text("approved")
                    page.locator("#pause-dispatch").click()
                    expect(page.locator("#dispatch-progress")).to_contain_text("paused")
                    page.locator("#resume-dispatch").click()
                    expect(page.locator("#dispatch-progress")).to_contain_text("approved")
                    browser.close()
                assert transport.await_count == 1
                assert not hasattr(app.state, "customer_comms_worker")
                print("Browser workflow passed; one mocked internal test; live worker disabled.")
            finally:
                server.should_exit = True
                thread.join(timeout=5)


if __name__ == "__main__":
    main()
