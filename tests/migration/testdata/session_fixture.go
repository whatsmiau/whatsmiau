package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"time"

	_ "github.com/lib/pq"
	_ "github.com/mattn/go-sqlite3"
	"github.com/polymorfa/hypermeow/proto/waAdv"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/store/sqlstore"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/libsignal-protocol-go/ecc"
	"github.com/polymorfa/libsignal-protocol-go/keys/prekey"
	"github.com/polymorfa/libsignal-protocol-go/protocol"
	"github.com/polymorfa/libsignal-protocol-go/session"
	"github.com/polymorfa/libsignal-protocol-go/state/record"
	"github.com/polymorfa/libsignal-protocol-go/util/optional"
)

var (
	owner      = types.NewADJID("15550101001", 0, 1)
	orphan     = types.NewADJID("15550101002", 0, 1)
	contact    = types.NewJID("15550101003", types.DefaultUserServer)
	contactLID = types.NewJID("15550101004", types.HiddenUserServer)
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

type envelope struct {
	Type    uint32
	Payload string
}

func makeDevice(ctx context.Context, container *sqlstore.Container, jid types.JID) *store.Device {
	device := container.NewDevice()
	device.ID = &jid
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignatureKey: make([]byte, 32),
		AccountSignature: make([]byte, 64), DeviceSignature: make([]byte, 64),
	}
	device.Platform = "Windows"
	must(device.Save(ctx))
	return device
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dialect, address, mode := os.Args[1], os.Args[2], os.Args[3]
	container, err := sqlstore.New(ctx, dialect, address, nil)
	must(err)
	defer container.Close()
	switch mode {
	case "seed":
		device, peer := makeDevice(ctx, container, owner), makeDevice(ctx, container, orphan)
		must(device.Contacts.PutContactName(ctx, contact, "Legacy", "Legacy contact"))
		must(device.LIDs.PutLIDMapping(ctx, contactLID, contact))
		must(device.ChatSettings.PutWASARootSecretID(ctx, contact, "legacy-root-id"))
		oneTime, err := peer.PreKeys.GenOnePreKey(ctx)
		must(err)
		bundle := prekey.NewBundle(peer.RegistrationID, uint32(orphan.Device), optional.NewOptionalUint32(oneTime.KeyID),
			peer.SignedPreKey.KeyID, ecc.NewDjbECPublicKey(*oneTime.Pub),
			ecc.NewDjbECPublicKey(*peer.SignedPreKey.Pub), *peer.SignedPreKey.Signature,
			peer.GetIdentityKeyPair().PublicKey())
		builder := session.NewBuilderFromSignal(device, contactLID.SignalAddress(), store.SignalProtobufSerializer)
		must(builder.ProcessBundle(ctx, bundle))
	case "snapshot":
		device, err := container.GetDevice(ctx, owner)
		must(err)
		detached, err := container.GetDevice(ctx, orphan)
		must(err)
		if device == nil || detached == nil {
			panic("a persisted device was lost")
		}
		lid, err := device.LIDs.GetLIDForPN(ctx, contact)
		must(err)
		pn, err := device.LIDs.GetPNForLID(ctx, lid)
		must(err)
		info, err := device.Contacts.GetContact(ctx, pn)
		must(err)
		rootID, err := device.ChatSettings.GetWASARootSecretID(ctx, contact)
		must(err)
		rawSession, err := device.Sessions.GetSession(ctx, lid.SignalAddress().String())
		must(err)
		session, err := record.NewSessionFromBytes(rawSession, store.SignalProtobufSerializer.Session, store.SignalProtobufSerializer.State)
		must(err)
		trusted, err := device.IsTrustedIdentity(ctx, lid.SignalAddress(), session.SessionState().RemoteIdentityKey())
		must(err)
		if session.SessionState().Version() != 3 || !trusted || info.FullName != "Legacy contact" || rootID != "legacy-root-id" || lid != contactLID || pn != contact {
			panic("legacy session, contact, alias or settings changed")
		}
		must(json.NewEncoder(os.Stdout).Encode(map[string]any{
			"device": device.ID.String(), "detached": detached.ID.String(),
			"identity": sha256.Sum256(device.IdentityKey.Pub[:]), "noise": sha256.Sum256(device.NoiseKey.Pub[:]),
			"session": sha256.Sum256(rawSession), "registration": device.RegistrationID,
		}))
	case "write":
		device, err := container.GetDevice(ctx, owner)
		must(err)
		if device == nil {
			panic("prior device is missing")
		}
		session, err := device.LoadSession(ctx, contactLID.SignalAddress())
		must(err)
		must(device.StoreSession(ctx, contactLID.SignalAddress(), session))
		must(device.Save(ctx))
	case "send-owner", "send-peer", "receive-owner", "receive-peer":
		jid, remote := owner, contactLID
		if mode == "send-peer" || mode == "receive-peer" {
			jid, remote = orphan, owner
		}
		device, err := container.GetDevice(ctx, jid)
		must(err)
		if device == nil {
			panic("fixture device not found")
		}
		serializer := store.SignalProtobufSerializer
		address := remote.SignalAddress()
		cipher := session.NewCipher(session.NewBuilderFromSignal(device, address, serializer), address)
		if mode == "send-owner" || mode == "send-peer" {
			encrypted, err := cipher.Encrypt(ctx, []byte("compatibility fixture"))
			must(err)
			must(json.NewEncoder(os.Stdout).Encode(envelope{
				Type: encrypted.Type(), Payload: base64.StdEncoding.EncodeToString(encrypted.Serialize()),
			}))
		} else {
			var input envelope
			must(json.NewDecoder(os.Stdin).Decode(&input))
			payload, err := base64.StdEncoding.DecodeString(input.Payload)
			must(err)
			var plain []byte
			switch input.Type {
			case protocol.PREKEY_TYPE:
				message, err := protocol.NewPreKeySignalMessageFromBytes(payload, serializer.PreKeySignalMessage, serializer.SignalMessage)
				must(err)
				plain, err = cipher.DecryptMessage(ctx, message)
				must(err)
			case protocol.WHISPER_TYPE:
				message, err := protocol.NewSignalMessageFromBytes(payload, serializer.SignalMessage)
				must(err)
				plain, err = cipher.Decrypt(ctx, message)
				must(err)
			default:
				panic("unknown fixture envelope")
			}
			if string(plain) != "compatibility fixture" {
				panic("unexpected fixture cleartext")
			}
		}
	case "schema":
		db, err := sql.Open(dialect, address)
		must(err)
		defer db.Close()
		var version int
		must(db.QueryRowContext(ctx, "SELECT version FROM whatsmeow_version").Scan(&version))
		fmt.Println(version)
	default:
		panic("unknown fixture mode")
	}
}
