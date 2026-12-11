package whatsmiau

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

const (
	testPreviewChannel = "120363000000000011@newsletter"
	testPreviewGroup   = "120363000000000022@g.us"
)

// TestUploadLinkPreviewHQ_ChannelUsesTheUnencryptedUpload covers the big card
// in channels: the image goes through the channel upload, which has no media
// key, and its handle is kept for the send request.
func TestUploadLinkPreviewHQ_ChannelUsesTheUnencryptedUpload(t *testing.T) {
	uploader := &fakeUploader{}
	upload := &linkPreviewUpload{client: uploader, to: mustParseJID(t, testPreviewChannel)}
	info := &linkPreviewInfo{}

	if err := (&Whatsmiau{}).uploadLinkPreviewHQ(context.Background(), upload, info, []byte("image"), 760, 1024); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if uploader.called != "newsletter" {
		t.Fatalf("expected the channel upload, got %q", uploader.called)
	}
	if info.hqDirectPath != "/plain" || info.hqHandle != "handle-1" {
		t.Fatalf("expected the channel direct path and handle, got %q and %q", info.hqDirectPath, info.hqHandle)
	}
	if info.hqWidth != 760 || info.hqHeight != 1024 {
		t.Fatalf("expected the original dimensions, got %dx%d", info.hqWidth, info.hqHeight)
	}
	if len(info.hqMediaKey) != 0 || len(info.hqEncSHA256) != 0 || info.hqMediaKeyTs != 0 {
		t.Fatalf("channel uploads are not encrypted, got key=%q enc=%q ts=%d", info.hqMediaKey, info.hqEncSHA256, info.hqMediaKeyTs)
	}
}

func TestUploadLinkPreviewHQ_OtherChatsKeepTheEncryptedUpload(t *testing.T) {
	uploader := &fakeUploader{}
	upload := &linkPreviewUpload{client: uploader, to: mustParseJID(t, testPreviewGroup)}
	info := &linkPreviewInfo{}

	if err := (&Whatsmiau{}).uploadLinkPreviewHQ(context.Background(), upload, info, []byte("image"), 400, 300); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if uploader.called != "upload" {
		t.Fatalf("expected the encrypted upload, got %q", uploader.called)
	}
	if info.hqDirectPath != "/enc" || string(info.hqMediaKey) != "key" || string(info.hqEncSHA256) != "enc" || info.hqMediaKeyTs == 0 {
		t.Fatalf("expected the encrypted upload fields, got %+v", info)
	}
	if info.hqHandle != "" {
		t.Fatalf("only channel messages carry an upload handle, got %q", info.hqHandle)
	}
}

// A channel upload without a handle cannot be referenced by the message, so
// the card stays small instead of pointing at an image nobody can load.
func TestUploadLinkPreviewHQ_ChannelWithoutHandleFails(t *testing.T) {
	upload := &linkPreviewUpload{client: &fakeUploader{noHandle: true}, to: mustParseJID(t, testPreviewChannel)}
	info := &linkPreviewInfo{}

	if err := (&Whatsmiau{}).uploadLinkPreviewHQ(context.Background(), upload, info, []byte("image"), 400, 300); err == nil {
		t.Fatal("expected an error for a channel upload without a handle")
	}
	if info.hqDirectPath != "" || info.hqHandle != "" {
		t.Fatalf("expected no HQ image after the failure, got %+v", info)
	}
}

func TestLinkPreviewSendExtra(t *testing.T) {
	if extra := linkPreviewSendExtra(nil); extra != nil {
		t.Fatalf("expected no extra without a card, got %+v", extra)
	}
	if extra := linkPreviewSendExtra(&linkPreviewInfo{hqDirectPath: "/enc", hqMediaKey: []byte("key")}); extra != nil {
		t.Fatalf("expected no extra outside channels, got %+v", extra)
	}
	extra := linkPreviewSendExtra(&linkPreviewInfo{hqDirectPath: "/plain", hqHandle: "handle-1"})
	if len(extra) != 1 || extra[0].MediaHandle != "handle-1" {
		t.Fatalf("expected the channel upload handle, got %+v", extra)
	}
}

// TestBuildSendTextMessage_ChannelCardHasNoEncryptionFields mirrors what the
// official clients post in channels: direct path, plaintext hash and
// dimensions, without a media key.
func TestBuildSendTextMessage_ChannelCardHasNoEncryptionFields(t *testing.T) {
	msg := buildSendTextMessage(&SendText{
		Text: "see https://example.com/product",
		linkPreviewInfo: &linkPreviewInfo{
			url: "https://example.com/product", title: "Product", thumbnail: []byte("thumb"),
			hqDirectPath: "/plain", hqSHA256: []byte("sha"), hqHandle: "handle-1", hqWidth: 760, hqHeight: 1024,
		},
	}, nil, false)

	ext := msg.GetExtendedTextMessage()
	if ext == nil {
		t.Fatal("expected an extended text message")
	}
	if ext.GetThumbnailDirectPath() != "/plain" || string(ext.GetThumbnailSHA256()) != "sha" {
		t.Fatalf("expected the channel image reference, got path=%q sha=%q", ext.GetThumbnailDirectPath(), ext.GetThumbnailSHA256())
	}
	if ext.GetThumbnailWidth() != 760 || ext.GetThumbnailHeight() != 1024 {
		t.Fatalf("expected the original dimensions, got %dx%d", ext.GetThumbnailWidth(), ext.GetThumbnailHeight())
	}
	if ext.MediaKey != nil || ext.ThumbnailEncSHA256 != nil || ext.MediaKeyTimestamp != nil {
		t.Fatalf("channel cards carry no encryption fields, got key=%v enc=%v ts=%v", ext.MediaKey, ext.ThumbnailEncSHA256, ext.MediaKeyTimestamp)
	}
}

func TestBuildSendTextMessage_EncryptedCardKeepsItsFields(t *testing.T) {
	msg := buildSendTextMessage(&SendText{
		Text: "see https://example.com/product",
		linkPreviewInfo: &linkPreviewInfo{
			url: "https://example.com/product", title: "Product", thumbnail: []byte("thumb"),
			hqDirectPath: "/enc", hqSHA256: []byte("sha"), hqEncSHA256: []byte("enc"), hqMediaKey: []byte("key"), hqMediaKeyTs: 1700000000,
			hqWidth: 400, hqHeight: 300,
		},
	}, nil, false)

	ext := msg.GetExtendedTextMessage()
	if string(ext.GetMediaKey()) != "key" || string(ext.GetThumbnailEncSHA256()) != "enc" || ext.GetMediaKeyTimestamp() != 1700000000 {
		t.Fatalf("expected the encryption fields outside channels, got key=%q enc=%q ts=%d", ext.GetMediaKey(), ext.GetThumbnailEncSHA256(), ext.GetMediaKeyTimestamp())
	}
}

// previewImageServer serves a page with an og:image and the image itself.
func previewImageServer(t *testing.T) *httptest.Server {
	t.Helper()
	jpegBytes := encodeTestJPEG(t, 400, 300)
	mux := http.NewServeMux()
	var srv *httptest.Server
	mux.HandleFunc("/page", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.Write([]byte(`<html><head><title>Product</title><meta property="og:image" content="` + srv.URL + `/img.jpg"></head></html>`))
	})
	mux.HandleFunc("/img.jpg", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/jpeg")
		w.Write(jpegBytes)
	})
	srv = httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// The caller-supplied card and the fetched page both take the channel upload.
func TestLinkPreview_ChannelGetsTheBigCard(t *testing.T) {
	srv := previewImageServer(t)
	s := &Whatsmiau{linkPreviewClient: srv.Client()}
	channel := mustParseJID(t, testPreviewChannel)

	t.Run("caller-supplied card", func(t *testing.T) {
		uploader := &fakeUploader{}
		info, err := s.buildCustomLinkPreview(context.Background(), &SendText{
			Text: "Buy it: " + srv.URL + "/page", LinkPreview: true, LinkPreviewImage: srv.URL + "/img.jpg", LinkPreviewTitle: "Product",
		}, &linkPreviewUpload{client: uploader, to: channel})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if uploader.called != "newsletter" || info.hqDirectPath != "/plain" || info.hqHandle != "handle-1" {
			t.Fatalf("expected the channel upload, got called=%q info=%+v", uploader.called, info)
		}
		if info.hqWidth != 400 || info.hqHeight != 300 || len(info.thumbnail) == 0 {
			t.Fatalf("expected the image dimensions and the inline thumbnail, got %dx%d thumb=%d", info.hqWidth, info.hqHeight, len(info.thumbnail))
		}
	})

	t.Run("fetched page", func(t *testing.T) {
		uploader := &fakeUploader{}
		info, err := s.fetchLinkPreview(context.Background(), "see "+srv.URL+"/page", &linkPreviewUpload{client: uploader, to: channel})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if uploader.called != "newsletter" || info.hqHandle != "handle-1" {
			t.Fatalf("expected the channel upload, got called=%q info=%+v", uploader.called, info)
		}
	})

	t.Run("small card when the upload is not requested", func(t *testing.T) {
		info, err := s.buildCustomLinkPreview(context.Background(), &SendText{
			Text: "Buy it: " + srv.URL + "/page", LinkPreview: true, LinkPreviewImage: srv.URL + "/img.jpg", LinkPreviewTitle: "Product",
		}, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if info.hqDirectPath != "" || info.hqHandle != "" || len(info.thumbnail) == 0 {
			t.Fatalf("expected only the inline thumbnail, got %+v", info)
		}
	})

	t.Run("failed channel upload keeps the small card", func(t *testing.T) {
		info, err := s.buildCustomLinkPreview(context.Background(), &SendText{
			Text: "Buy it: " + srv.URL + "/page", LinkPreview: true, LinkPreviewImage: srv.URL + "/img.jpg", LinkPreviewTitle: "Product",
		}, &linkPreviewUpload{client: &fakeUploader{noHandle: true}, to: channel})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if info.hqDirectPath != "" || info.hqHandle != "" || len(info.thumbnail) == 0 {
			t.Fatalf("expected the card to fall back to the inline thumbnail, got %+v", info)
		}
		if extra := linkPreviewSendExtra(info); extra != nil {
			t.Fatalf("expected no upload handle after the failure, got %+v", extra)
		}
	})
}

// A reused SendText must not carry the card of the previous call: neither the
// matched URL nor the channel upload handle, which would go out as media_id.
func TestAttachLinkPreview_ReusedSendTextDropsThePreviousCard(t *testing.T) {
	jpegBytes := encodeTestJPEG(t, 400, 300)
	pageDown := false
	var srv *httptest.Server
	mux := http.NewServeMux()
	mux.HandleFunc("/page", func(w http.ResponseWriter, r *http.Request) {
		if pageDown {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/html")
		w.Write([]byte(`<html><head><title>Product</title><meta property="og:image" content="` + srv.URL + `/img.jpg"></head></html>`))
	})
	mux.HandleFunc("/img.jpg", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/jpeg")
		w.Write(jpegBytes)
	})
	srv = httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	s := &Whatsmiau{linkPreviewClient: srv.Client()}
	channel := mustParseJID(t, testPreviewChannel)
	data := &SendText{Text: "first " + srv.URL + "/page", LinkPreview: true}

	s.attachLinkPreview(context.Background(), data, &fakeUploader{}, channel)
	if extra := linkPreviewSendExtra(data.linkPreviewInfo); len(extra) != 1 || extra[0].MediaHandle != "handle-1" {
		t.Fatalf("expected the first send to carry the channel upload handle, got %+v", extra)
	}

	t.Run("preview fetch fails", func(t *testing.T) {
		pageDown = true
		t.Cleanup(func() { pageDown = false })
		data.Text = "second " + srv.URL + "/page"

		s.attachLinkPreview(context.Background(), data, &fakeUploader{}, channel)
		if data.linkPreviewInfo != nil {
			t.Fatalf("expected no card after the failed fetch, got %+v", data.linkPreviewInfo)
		}
		if extra := linkPreviewSendExtra(data.linkPreviewInfo); extra != nil {
			t.Fatalf("expected no upload handle from the previous send, got %+v", extra)
		}
		msg := buildSendTextMessage(data, nil, false)
		if ext := msg.GetExtendedTextMessage(); ext.GetMatchedText() != "" || ext.GetThumbnailDirectPath() != "" {
			t.Fatalf("expected plain text without the previous card, got matched=%q path=%q", ext.GetMatchedText(), ext.GetThumbnailDirectPath())
		}
		if text := msg.GetConversation() + msg.GetExtendedTextMessage().GetText(); text != data.Text {
			t.Fatalf("expected the current text, got %q", text)
		}
	})

	t.Run("only the upload fails", func(t *testing.T) {
		data.Text = "third " + srv.URL + "/page"

		s.attachLinkPreview(context.Background(), data, &fakeUploader{noHandle: true}, channel)
		if data.linkPreviewInfo == nil || len(data.linkPreviewInfo.thumbnail) == 0 {
			t.Fatalf("expected the card of this call with its inline thumbnail, got %+v", data.linkPreviewInfo)
		}
		if data.linkPreviewInfo.hqDirectPath != "" || data.linkPreviewInfo.hqHandle != "" {
			t.Fatalf("expected no HQ image after the failed upload, got %+v", data.linkPreviewInfo)
		}
		if extra := linkPreviewSendExtra(data.linkPreviewInfo); extra != nil {
			t.Fatalf("expected no upload handle from the first send, got %+v", extra)
		}
	})

	t.Run("preview turned off", func(t *testing.T) {
		data.Text = "first " + srv.URL + "/page"
		s.attachLinkPreview(context.Background(), data, &fakeUploader{}, channel)
		data.LinkPreview = false

		s.attachLinkPreview(context.Background(), data, &fakeUploader{}, channel)
		if data.linkPreviewInfo != nil {
			t.Fatalf("expected no card once the preview is off, got %+v", data.linkPreviewInfo)
		}
	})
}
