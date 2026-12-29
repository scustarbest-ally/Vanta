package com.vanta.app;

import android.app.Activity;
import android.os.Bundle;
import android.util.Base64;
import android.view.View;
import android.view.Window;
import android.webkit.JavascriptInterface;
import android.webkit.WebChromeClient;
import android.webkit.WebSettings;
import android.webkit.WebView;
import android.webkit.WebViewClient;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class MainActivity extends Activity {
    private WebView webView;
    private final ExecutorService executor = Executors.newFixedThreadPool(8);

    private void dispatchCallback(final String reqId, final String result, final String error) {
        try {
            final String b64Res = Base64.encodeToString(result.getBytes("UTF-8"), Base64.NO_WRAP);
            final String b64Err = Base64.encodeToString(error.getBytes("UTF-8"), Base64.NO_WRAP);
            final String js = "window.__vantaNativeCb('" + reqId + "','" + b64Res + "','" + b64Err + "');";
            runOnUiThread(new Runnable() {
                @Override
                public void run() {
                    if (webView != null) {
                        webView.evaluateJavascript(js, null);
                    }
                }
            });
        } catch (Throwable ignored) {
        }
    }

    public class NativeBridge {
        @JavascriptInterface
        public void fetchAsync(final String reqId, final String urlStr, final String referer, final String charset) {
            executor.execute(new Runnable() {
                @Override
                public void run() {
                    String result = "";
                    String error = "";
                    HttpURLConnection conn = null;
                    try {
                        URL url = new URL(urlStr);
                        conn = (HttpURLConnection) url.openConnection();
                        conn.setInstanceFollowRedirects(true);
                        conn.setConnectTimeout(5000);
                        conn.setReadTimeout(8000);
                        conn.setRequestMethod("GET");
                        conn.setRequestProperty("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36");
                        conn.setRequestProperty("Accept", "*/*");
                        conn.setRequestProperty("Accept-Language", "zh-CN,zh;q=0.9");
                        if (referer != null && referer.length() > 0) {
                            conn.setRequestProperty("Referer", referer);
                        }
                        int code = conn.getResponseCode();
                        InputStream is = (code >= 200 && code < 400) ? conn.getInputStream() : conn.getErrorStream();
                        if (is != null) {
                            ByteArrayOutputStream baos = new ByteArrayOutputStream();
                            byte[] buf = new byte[8192];
                            int len;
                            while ((len = is.read(buf)) != -1) {
                                baos.write(buf, 0, len);
                            }
                            is.close();
                            String cs = (charset != null && charset.length() > 0) ? charset : "UTF-8";
                            result = baos.toString(cs);
                        }
                        if (code < 200 || code >= 400) {
                            error = "HTTP " + code;
                        }
                    } catch (Throwable e) {
                        error = e.getClass().getSimpleName() + ": " + (e.getMessage() != null ? e.getMessage() : "");
                    } finally {
                        if (conn != null) conn.disconnect();
                    }
                    dispatchCallback(reqId, result, error);
                }
            });
        }

        @JavascriptInterface
        public void postAsync(final String reqId, final String urlStr, final String body, final String authHeader) {
            executor.execute(new Runnable() {
                @Override
                public void run() {
                    String result = "";
                    String error = "";
                    HttpURLConnection conn = null;
                    try {
                        URL url = new URL(urlStr);
                        conn = (HttpURLConnection) url.openConnection();
                        conn.setInstanceFollowRedirects(true);
                        conn.setConnectTimeout(10000);
                        conn.setReadTimeout(35000);
                        conn.setRequestMethod("POST");
                        conn.setDoOutput(true);
                        conn.setRequestProperty("Content-Type", "application/json; charset=UTF-8");
                        conn.setRequestProperty("Accept", "application/json");
                        conn.setRequestProperty("User-Agent", "Vanta/2.2 Android");
                        if (authHeader != null && authHeader.length() > 0) {
                            conn.setRequestProperty("Authorization", authHeader);
                        }
                        byte[] payload = (body != null ? body : "{}").getBytes("UTF-8");
                        OutputStream os = conn.getOutputStream();
                        os.write(payload);
                        os.flush();
                        os.close();

                        int code = conn.getResponseCode();
                        InputStream is = (code >= 200 && code < 400) ? conn.getInputStream() : conn.getErrorStream();
                        if (is != null) {
                            ByteArrayOutputStream baos = new ByteArrayOutputStream();
                            byte[] buf = new byte[8192];
                            int len;
                            while ((len = is.read(buf)) != -1) {
                                baos.write(buf, 0, len);
                            }
                            is.close();
                            result = baos.toString("UTF-8");
                        }
                        if (code < 200 || code >= 400) {
                            String brief = result.length() > 260 ? result.substring(0, 260) : result;
                            error = "HTTP " + code + (brief.length() > 0 ? (" · " + brief) : "");
                        }
                    } catch (Throwable e) {
                        error = e.getClass().getSimpleName() + ": " + (e.getMessage() != null ? e.getMessage() : "");
                    } finally {
                        if (conn != null) conn.disconnect();
                    }
                    dispatchCallback(reqId, result, error);
                }
            });
        }

        @JavascriptInterface
        public void exitApp() {
            runOnUiThread(new Runnable() {
                @Override
                public void run() {
                    finish();
                }
            });
        }
    }

    @Override
    protected void onCreate(Bundle savedInstanceState) {
        super.onCreate(savedInstanceState);
        Window win = getWindow();
        if (win != null) {
            win.setStatusBarColor(0xFFFFFFFF);
            win.setNavigationBarColor(0xFFFFFFFF);
            View decor = win.getDecorView();
            if (decor != null) {
                decor.setSystemUiVisibility(0x00002000);
            }
        }
        webView = new WebView(this);
        webView.setBackgroundColor(0xFFF8F9FA);
        WebSettings settings = webView.getSettings();
        settings.setJavaScriptEnabled(true);
        settings.setDomStorageEnabled(true);
        settings.setAllowFileAccess(true);
        settings.setAllowUniversalAccessFromFileURLs(true);
        settings.setDatabaseEnabled(true);
        settings.setMixedContentMode(0);
        webView.addJavascriptInterface(new NativeBridge(), "VantaNative");
        webView.setWebViewClient(new WebViewClient());
        webView.setWebChromeClient(new WebChromeClient());
        setContentView(webView);
        webView.loadUrl("file:///android_asset/index.html");
    }

    @Override
    public void onBackPressed() {
        if (webView != null) {
            webView.evaluateJavascript("if (window.__vantaHandleBack) { window.__vantaHandleBack(); } else if (window.VantaNative) { window.VantaNative.exitApp(); }", null);
        } else {
            super.onBackPressed();
        }
    }
}
