package tapehardware

import (
	"errors"
	"fmt"
	"log"
	. "ltfs-vof/utils"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/kbj/mtx"
)

// tape drive device info read from json file
type TapeDriveDevice struct {
	Slot       int    `json:"slot"`
	Device     string `json:"Device"`
	MountPoint string `json:"MountPoint"`
}

type RealTapeLibrary struct {
	mtx        *mtx.Changer
	drives     []TapeDrive
	cartridges []TapeCartridge
	logger     *Logger
}

func NewRealTapeLibrary(libraryDevice string, tapeDevices map[int]*TapeDriveDevice, logger *Logger) *RealTapeLibrary {

	// create the drives
	var rtl RealTapeLibrary
	rtl.logger = logger

	// initialize mtx
	rtl.mtx = mtx.NewChanger(NewSpectraChanger(libraryDevice))
	logger.Event("Library device: ", libraryDevice)

	// find cartridges in drives
	drives, err := rtl.mtx.Drives()
	if err != nil {
		logger.Fatal("Unable to get drive info from library ", libraryDevice, ": ", err)
	}
	// see if drives have cartridges in them
	for d, drive := range drives {
		var thisDrive *RealTapeDrive
		// if it then create a cartridge, assign it a home cell and put it on the cartridge list
		var cartridge *RealTapeCartridge
		if drive.Type == mtx.DataTransferSlot && drive.Vol != nil {
			// return it to the slot it was loaded from if the library reports one
			slot := drive.Vol.Home
			if slot <= 0 {
				slot = rtl.findFreeSlot()
				logger.Event("Cartridge ", drive.Vol.Serial, " in mtx drive ", drive.Num, " has no home slot reported, will return it to free slot ", slot)
			}
			cartridge = NewRealTapeCartridge(slot, mtx.DataTransferSlot, drive.Vol.Serial)
			rtl.cartridges = append(rtl.cartridges, cartridge)
		}

		// every drive the library reports must have an entry in the config file
		info, ok := tapeDevices[d]
		if !ok || info == nil {
			logger.Fatal("Library reports drive ", d, " (mtx drive ", drive.Num, ") but the config file has no TapeDevices entry \"", d, "\"")
		}
		volser := "none"
		if cartridge != nil {
			volser = cartridge.Name()
		}
		logger.Event("Drive ", d, ": mtx drive ", drive.Num, "  device ", info.Device, "  mountpoint ", info.MountPoint, "  cartridge ", volser)

		// create the drive, unmount it (cleans up an ltfs left running by an earlier run) and then put it on list
		thisDrive = NewRealTapeDrive(d, drive.Num, cartridge, info, logger)
		if err := thisDrive.Unmount(); err != nil {
			logger.Fatal("Drive ", d, " could not be released at startup: ", err)
		}
		rtl.drives = append(rtl.drives, thisDrive)
	}

	// find cartridges in slots
	slots, err := rtl.mtx.Slots()
	if err != nil {
		logger.Fatal("Unable to get cartridge info from library ", libraryDevice, ": ", err)
	}
	for _, slot := range slots {
		if slot.Type == mtx.StorageSlot && slot.Vol != nil {
			rtl.cartridges = append(rtl.cartridges, NewRealTapeCartridge(slot.Num, slot.Type, slot.Vol.Serial))
			logger.Event("Cartridge ", slot.Vol.Serial, " in slot ", slot.Num)
		}
	}
	return &rtl
}
func (rtl *RealTapeLibrary) Print() {
	drives, err := rtl.mtx.Drives()
	if err != nil {
		log.Fatal("Unable to get drive list")
	}
	for _, drive := range drives {
		fmt.Println("Drive: ", drive)
	}
	slots, err := rtl.mtx.Slots()
	if err != nil {
		log.Fatal("Unable to get slot list")
	}
	for _, slot := range slots {
		fmt.Println("Slot: ", slot)
	}
}

// returns copies so callers that filter the lists (e.g. slices.DeleteFunc) cannot change the library's own lists
func (rtl *RealTapeLibrary) Audit() ([]TapeDrive, []TapeCartridge) {
	return slices.Clone(rtl.drives), slices.Clone(rtl.cartridges)
}
func (rtl *RealTapeLibrary) Load(cart1 TapeCartridge, drive1 TapeDrive) error {
	// change to real cart and drives
	cart := cart1.(*RealTapeCartridge)
	drive := drive1.(*RealTapeDrive)

	// get cart and drive slots and perform load
	cartSlot := cart.GetSlot()
	driveSlot := drive.GetSlot()
	rtl.logger.Event("mtx load: cartridge ", cart.Name(), " from slot ", cartSlot, " into mtx drive ", driveSlot, " (", drive.Device(), ")")
	if err := rtl.mtx.Load(cartSlot, driveSlot); err != nil {
		return fmt.Errorf("mtx load of cartridge %s from slot %d into mtx drive %d (%s) failed: %w",
			cart.Name(), cartSlot, driveSlot, drive.Device(), err)
	}
	rtl.logger.Event("mtx load complete: cartridge ", cart.Name(), " in mtx drive ", driveSlot)

	// update drive cartridge held
	drive.SetCart(cart)

	return nil
}
func (rtl *RealTapeLibrary) Unload(drive1 TapeDrive) error {
	// change to real cart and drives
	drive := drive1.(*RealTapeDrive)

	// get slot from cartridge in drive
	cart1, exists := drive.GetCart()
	if !exists {
		return fmt.Errorf("unload requested for mtx drive %d (%s) but it has no cartridge", drive.GetSlot(), drive.Device())
	}
	cart := cart1.(*RealTapeCartridge)
	// get cartridge and drive slot
	cartSlot := cart.GetSlot()
	driveSlot := drive.GetSlot()

	rtl.logger.Event("mtx unload: cartridge ", cart.Name(), " from mtx drive ", driveSlot, " (", drive.Device(), ") to slot ", cartSlot)
	if err := rtl.mtx.Unload(cartSlot, driveSlot); err != nil {
		return fmt.Errorf("mtx unload of cartridge %s from mtx drive %d (%s) to slot %d failed: %w",
			cart.Name(), driveSlot, drive.Device(), cartSlot, err)
	}
	rtl.logger.Event("mtx unload complete: cartridge ", cart.Name(), " in slot ", cartSlot)

	// set drive to no cartridge
	drive.ClearCart()
	return nil
}

// find first free slot
func (rtl *RealTapeLibrary) findFreeSlot() int {
	slots, err := rtl.mtx.Slots()
	if err != nil {
		rtl.logger.Fatal("Unable to get cartridge info: ", err)
	}
	for _, s := range slots {
		if s.Vol == nil {
			return s.Num
		}
	}
	rtl.logger.Fatal("No free slots available to return a cartridge found in a drive")
	return 0
}

// **** REAL TAPE DRIVE ********
type RealTapeDrive struct {
	id              int
	slot            int
	driveInfo       *TapeDriveDevice
	cartridge       *RealTapeCartridge
	cartridgeExists bool
	logger          *Logger
}

func NewRealTapeDrive(id, slot int, cartridge *RealTapeCartridge, info *TapeDriveDevice, logger *Logger) *RealTapeDrive {
	var rtd RealTapeDrive
	rtd.id = id
	rtd.slot = slot
	rtd.driveInfo = info
	rtd.logger = logger
	if cartridge != nil {
		rtd.cartridgeExists = true
		rtd.cartridge = cartridge
	} else {
		rtd.cartridgeExists = false
	}

	return &rtd
}
func (rtd RealTapeDrive) Print() {
	fmt.Println("id: ", rtd.id, "  slot: ", rtd.slot, "  device: ", rtd.driveInfo.Device, "  cart: ", rtd.cartridge)
}
func (rtd *RealTapeDrive) GetSlot() int {
	return rtd.slot
}
func (rtd *RealTapeDrive) GetCart() (TapeCartridge, bool) {
	if rtd.cartridge == nil {
		return nil, false
	}
	return rtd.cartridge, rtd.cartridgeExists
}
func (rtd *RealTapeDrive) SetCart(cart *RealTapeCartridge) {
	rtd.cartridgeExists = true
	rtd.cartridge = cart
}
func (rtd *RealTapeDrive) ClearCart() {
	rtd.cartridgeExists = false
	rtd.cartridge = nil
}

// returns the version files and block files found on the tape
func (rtd RealTapeDrive) MountLTFS() (map[string]string, map[string]string, error) {
	// make sure nothing is mounted on the mount point and no ltfs still holds the device
	if err := rtd.Unmount(); err != nil {
		return nil, nil, err
	}
	devname := fmt.Sprintf("devname=%s", rtd.driveInfo.Device)

	rtd.logger.Event("Running: ltfs -o ", devname, " ", rtd.driveInfo.MountPoint)
	out, err := exec.Command("ltfs", "-o", devname, rtd.driveInfo.MountPoint).CombinedOutput()
	if err != nil {
		return nil, nil, fmt.Errorf("ltfs mount of %s on %s failed: %w\nltfs output:\n%s",
			rtd.driveInfo.Device, rtd.driveInfo.MountPoint, err, strings.TrimSpace(string(out)))
	}
	rtd.logger.Event("ltfs mount of ", rtd.driveInfo.Device, " on ", rtd.driveInfo.MountPoint, " succeeded, output:\n", strings.TrimSpace(string(out)))

	vfiles, bfiles, err := FindVersionAndBlockFiles(rtd.driveInfo.MountPoint)
	if err != nil {
		return nil, nil, fmt.Errorf("unable to scan %s after mounting %s: %w", rtd.driveInfo.MountPoint, rtd.driveInfo.Device, err)
	}
	rtd.logger.Event("Found ", len(vfiles), " version files and ", len(bfiles), " block files on ", rtd.driveInfo.MountPoint)
	return vfiles, bfiles, nil
}

// how long to wait for ltfs to write its index and exit after umount
const ltfsExitTimeout = 10 * time.Minute
const ltfsPollInterval = 5 * time.Second

// Unmount unmounts the mount point and waits until the ltfs process for this drive
// has exited, so the drive is free for mtx and scsiinfo. umount of a FUSE mount
// returns before ltfs has finished writing the index and released the drive.
// Returns nil right away if nothing is mounted and no ltfs is running for the drive.
func (rtd RealTapeDrive) Unmount() error {
	mountPoint := rtd.driveInfo.MountPoint
	device := rtd.driveInfo.Device
	start := time.Now()
	attempt := 0
	for {
		mounted := isMounted(mountPoint)
		pids := ltfsPidsForDevice(device)
		if !mounted && len(pids) == 0 {
			if attempt > 0 {
				rtd.logger.Event("Drive ", rtd.id, " (", device, ") released after ", time.Since(start).Round(time.Second))
			}
			return nil
		}
		attempt++
		if mounted {
			out, err := exec.Command("umount", mountPoint).CombinedOutput()
			if err != nil {
				rtd.logger.Event("umount ", mountPoint, " attempt ", attempt, " returned: ", err, " output: ", strings.TrimSpace(string(out)))
			} else {
				rtd.logger.Event("umount ", mountPoint, " succeeded, waiting for ltfs to exit")
			}
		} else {
			rtd.logger.Event("Waiting for ltfs (pids ", pids, ") on ", device, " to exit, ", time.Since(start).Round(time.Second), " elapsed")
		}
		if time.Since(start) > ltfsExitTimeout {
			return fmt.Errorf("drive %d (%s) still busy after %s: mounted on %s=%v, ltfs pids=%v, processes holding device: %s",
				rtd.id, device, ltfsExitTimeout, mountPoint, mounted, pids, deviceHolders(device))
		}
		time.Sleep(ltfsPollInterval)
	}
}

// isMounted reports whether mountPoint appears in /proc/mounts
func isMounted(mountPoint string) bool {
	data, err := os.ReadFile("/proc/mounts")
	if err != nil {
		return false
	}
	target := filepath.Clean(mountPoint)
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[1] == target {
			return true
		}
	}
	return false
}

// ltfsPidsForDevice returns the pids of ltfs processes started with devname=<device>
func ltfsPidsForDevice(device string) []int {
	var pids []int
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}
	want := "devname=" + device
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		cmdline, err := os.ReadFile(filepath.Join("/proc", e.Name(), "cmdline"))
		if err != nil {
			continue
		}
		args := strings.Split(string(cmdline), "\x00")
		if len(args) == 0 || filepath.Base(args[0]) != "ltfs" {
			continue
		}
		for _, a := range args {
			if a == want {
				pids = append(pids, pid)
				break
			}
		}
	}
	return pids
}

// deviceHolders lists processes that have the device open (like fuser), for error messages
func deviceHolders(device string) string {
	var holders []string
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return "unknown"
	}
	for _, e := range entries {
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		fdDir := filepath.Join("/proc", e.Name(), "fd")
		fds, err := os.ReadDir(fdDir)
		if err != nil {
			continue
		}
		for _, fd := range fds {
			link, err := os.Readlink(filepath.Join(fdDir, fd.Name()))
			if err == nil && link == device {
				comm, _ := os.ReadFile(filepath.Join("/proc", e.Name(), "comm"))
				holders = append(holders, fmt.Sprintf("%s(pid %s)", strings.TrimSpace(string(comm)), e.Name()))
				break
			}
		}
	}
	if len(holders) == 0 {
		return "none found"
	}
	return strings.Join(holders, ", ")
}
func (rtd RealTapeDrive) Device() string {
	return rtd.driveInfo.Device
}

const serialRetries = 5
const serialRetryDelay = 10 * time.Second

func (rtd RealTapeDrive) SerialNumber() (string, error) {
	var lastErr error
	for attempt := 1; attempt <= serialRetries; attempt++ {
		value, err := exec.Command("scsiinfo", "-s", rtd.driveInfo.Device).Output()
		if err == nil {
			sn := strings.ReplaceAll(string(value), "'", "")
			sn = strings.ReplaceAll(sn, "Serial Number", "")
			sn = strings.ReplaceAll(sn, "\n", "")
			rtd.logger.Event("Drive ", rtd.id, " (", rtd.driveInfo.Device, ") serial number: ", sn)
			return sn, nil
		}
		stderr := ""
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			stderr = strings.TrimSpace(string(exitErr.Stderr))
		}
		lastErr = fmt.Errorf("scsiinfo -s %s failed: %w (stdout: %q, stderr: %q, processes holding device: %s)",
			rtd.driveInfo.Device, err, strings.TrimSpace(string(value)), stderr, deviceHolders(rtd.driveInfo.Device))
		// only a busy device is worth retrying
		if !strings.Contains(stderr, "busy") {
			break
		}
		rtd.logger.Event("Drive ", rtd.id, " serial number attempt ", attempt, " of ", serialRetries, " failed: ", lastErr)
		if attempt < serialRetries {
			time.Sleep(serialRetryDelay)
		}
	}
	return "", lastErr
}

//**** REAL TAPE CARTRIDGE ********

type RealTapeCartridge struct {
	currentSlot int
	slotType    mtx.SlotType
	volser      string
}

func NewRealTapeCartridge(slot int, slotType mtx.SlotType, volser string) *RealTapeCartridge {
	return &RealTapeCartridge{
		currentSlot: slot,
		slotType:    slotType,
		volser:      volser,
	}
}
func (rtc RealTapeCartridge) Print() {
	fmt.Println("slot: ", rtc.currentSlot, " type: ", rtc.slotType, "  volser: ", rtc.volser)
}
func (rtc RealTapeCartridge) Name() string {
	return rtc.volser
}
func (rtc *RealTapeCartridge) GetSlot() int {
	return rtc.currentSlot
}
func (rtc *RealTapeCartridge) UpdateSlot(slotType mtx.SlotType, slot int) {
	rtc.slotType = slotType
	rtc.currentSlot = slot
}

// **** MTX PROVIDER  ********
type Changer struct {
	device string
}

func NewSpectraChanger(device string) *Changer {

	return &Changer{
		device: device,
	}
}
func (c *Changer) Do(args ...string) ([]byte, error) {
	var returnValue []byte
	var err error
	switch len(args) {
	case 1:
		returnValue, err = exec.Command("mtx", "-f", c.device, args[0]).Output()
	case 2:
		returnValue, err = exec.Command("mtx", "-f", c.device, args[0], args[1]).Output()
	case 3:
		returnValue, err = exec.Command("mtx", "-f", c.device, args[0], args[1], args[2]).Output()
	default:
		log.Fatal("Invalid number of args")
	}
	// include mtx's stderr in the error so the reason for a failed move is not lost
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && len(exitErr.Stderr) > 0 {
			err = fmt.Errorf("mtx -f %s %s: %w: %s", c.device, strings.Join(args, " "), err, strings.TrimSpace(string(exitErr.Stderr)))
		} else {
			err = fmt.Errorf("mtx -f %s %s: %w", c.device, strings.Join(args, " "), err)
		}
	}
	return returnValue, err
}

// returns a map of version and block files with the key being the ULID and the
// the element being the path not including the mountpoint as it can change the next
// time the tape is mounted
const VersionSuffix = ".ver"
const BlockSuffix = ".blk"

func FindVersionAndBlockFiles(mountPoint string) (versionFiles, blockFiles map[string]string, walkErr error) {
	path := mountPoint
	versionFiles = make(map[string]string)
	blockFiles = make(map[string]string)
	err := filepath.Walk(path, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		version, block := false, false
		var key string

		// see if it has either a version of block suffix
		if strings.HasSuffix(path, VersionSuffix) {
			version = true
			// start key by trimming suffix
			key = strings.TrimSuffix(path, VersionSuffix)
		} else if strings.HasSuffix(path, BlockSuffix) {
			block = true
			// start key by trimming suffix
			key = strings.TrimSuffix(path, BlockSuffix)
		}
		// if neither suffix found then this is a directory
		if !version && !block {
			return nil
		}
		// trim the prefix off of key
		key = filepath.Base(key)

		// add to either version or the block map
		if version {
			versionFiles[key] = path
		} else if block {
			blockFiles[key] = path
		}
		return nil
	})

	return versionFiles, blockFiles, err
}
