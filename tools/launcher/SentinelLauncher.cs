// SentinelLauncher.cs — Native Windows desktop launcher & CLI for the Sentinel platform.
// Compiles with Windows built-in .NET Framework 4.x csc.exe (C# 5, zero third-party deps).
// Never reads .env, never runs `docker inspect` env blocks or unquieted `docker compose config`,
// and never passes `-v` to `docker compose down` (volumes are always preserved).

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Drawing;
using System.IO;
using System.Net;
using System.Net.Security;
using System.Runtime.InteropServices;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using System.Windows.Forms;

namespace SentinelLauncher
{
    internal static class NativeMethods
    {
        [DllImport("user32.dll")]
        internal static extern bool SetProcessDPIAware();

        [DllImport("kernel32.dll")]
        internal static extern bool AttachConsole(int dwProcessId);

        internal const int ATTACH_PARENT_PROCESS = -1;
    }

    internal sealed class ServiceRow
    {
        public string Name;
        public string Service;
        public string Profile;
        public string State;
        public string Health;
        public string Status;
    }

    internal sealed class StackSnapshot
    {
        public bool DockerReachable;
        public string DockerVersion;
        public string ErrorMessage;
        public List<ServiceRow> Services;
        public bool CollectorsActive;
        public bool AgentsActive;
        public bool ObsActive;
        public bool IngressUp;
        public bool FrontendUp;
        public bool GrafanaUp;

        public StackSnapshot()
        {
            Services = new List<ServiceRow>();
        }
    }

    internal static class SentinelProfiles
    {
        private static readonly HashSet<string> CollectorServices = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            "collector-tradfi", "collector-crypto", "collector-prediction", "collector-radar",
            "collector-filings", "collector-sar", "collector-civic", "collector-ais",
            "collector-adsb", "collector-geo", "collector-news", "collector-social",
            "collector-macro"
        };

        private static readonly HashSet<string> AgentServices = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            "reasoning", "ollama", "pattern-runner", "agents-fast", "agents-heavy",
            "factor-model", "auto-trader", "alert-manager"
        };

        private static readonly HashSet<string> ObsServices = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            "prometheus", "grafana", "kafka-ui"
        };

        public static readonly string CollectorServiceArgs =
            "collector-tradfi collector-crypto collector-prediction collector-radar " +
            "collector-filings collector-sar collector-civic collector-ais " +
            "collector-adsb collector-geo collector-news collector-social collector-macro";

        public static readonly string AgentServiceArgs =
            "reasoning ollama pattern-runner agents-fast agents-heavy " +
            "factor-model auto-trader alert-manager";

        public static string Classify(string serviceName)
        {
            if (string.IsNullOrEmpty(serviceName)) return "core";
            if (CollectorServices.Contains(serviceName)) return "collectors";
            if (AgentServices.Contains(serviceName)) return "agents";
            if (ObsServices.Contains(serviceName)) return "obs";
            return "core";
        }
    }

    internal static class RepoLocator
    {
        public static string FindRepoRoot(string explicitDir)
        {
            if (!string.IsNullOrEmpty(explicitDir))
            {
                try
                {
                    string full = Path.GetFullPath(explicitDir).TrimEnd('\\', '/');
                    return IsSentinelRepo(full) ? full : null;
                }
                catch
                {
                    return null;
                }
            }

            string envHome = Environment.GetEnvironmentVariable("SENTINEL_HOME");
            if (!string.IsNullOrEmpty(envHome))
            {
                try
                {
                    string full = Path.GetFullPath(envHome).TrimEnd('\\', '/');
                    if (IsSentinelRepo(full)) return full;
                }
                catch { }
            }

            string[] startDirs = new string[]
            {
                AppDomain.CurrentDomain.BaseDirectory,
                Environment.CurrentDirectory
            };

            foreach (string start in startDirs)
            {
                if (string.IsNullOrEmpty(start)) continue;
                DirectoryInfo dir = new DirectoryInfo(start.TrimEnd('\\', '/'));
                for (int depth = 0; depth < 4 && dir != null; depth++)
                {
                    string candidate = dir.FullName.TrimEnd('\\', '/');
                    if (IsSentinelRepo(candidate)) return candidate;
                    dir = dir.Parent;
                }
            }

            return null;
        }

        public static bool IsSentinelRepo(string dir)
        {
            if (string.IsNullOrEmpty(dir) || !Directory.Exists(dir)) return false;
            return File.Exists(Path.Combine(dir, "docker-compose.yml"))
                && Directory.Exists(Path.Combine(dir, "services"))
                && Directory.Exists(Path.Combine(dir, "shared"));
        }
    }

    internal static class DockerRunner
    {
        public static readonly string AllProfilesArgs = "--profile collectors --profile agents --profile obs";

        public static string FindDockerDesktopExe()
        {
            string[] candidates = new string[]
            {
                Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.ProgramFiles), "Docker", "Docker", "Docker Desktop.exe"),
                Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), "Docker", "Docker Desktop.exe")
            };
            foreach (string path in candidates)
            {
                if (File.Exists(path)) return path;
            }
            return null;
        }

        public static int RunCapture(string workingDir, string fileName, string arguments, int timeoutMs, out string stdout, out string stderr)
        {
            stdout = string.Empty;
            stderr = string.Empty;
            try
            {
                ProcessStartInfo psi = new ProcessStartInfo();
                psi.FileName = fileName;
                psi.Arguments = arguments;
                psi.WorkingDirectory = string.IsNullOrEmpty(workingDir) ? Environment.CurrentDirectory : workingDir;
                psi.UseShellExecute = false;
                psi.CreateNoWindow = true;
                psi.RedirectStandardOutput = true;
                psi.RedirectStandardError = true;
                psi.StandardOutputEncoding = Encoding.UTF8;
                psi.StandardErrorEncoding = Encoding.UTF8;

                using (Process proc = new Process())
                {
                    proc.StartInfo = psi;
                    StringBuilder outBuf = new StringBuilder();
                    StringBuilder errBuf = new StringBuilder();
                    object outLock = new object();
                    object errLock = new object();
                    proc.OutputDataReceived += delegate(object s, DataReceivedEventArgs e)
                    {
                        if (e.Data != null)
                        {
                            lock (outLock) { outBuf.AppendLine(e.Data); }
                        }
                    };
                    proc.ErrorDataReceived += delegate(object s, DataReceivedEventArgs e)
                    {
                        if (e.Data != null)
                        {
                            lock (errLock) { errBuf.AppendLine(e.Data); }
                        }
                    };

                    proc.Start();
                    proc.BeginOutputReadLine();
                    proc.BeginErrorReadLine();

                    if (!proc.WaitForExit(timeoutMs))
                    {
                        try { proc.Kill(); } catch { }
                        lock (outLock) { stdout = outBuf.ToString(); }
                        stderr = "Command timed out after " + (timeoutMs / 1000) + "s.";
                        return 124;
                    }
                    proc.WaitForExit();
                    lock (outLock) { stdout = outBuf.ToString(); }
                    lock (errLock) { stderr = errBuf.ToString(); }
                    return proc.ExitCode;
                }
            }
            catch (Exception ex)
            {
                stderr = ex.Message;
                return 127;
            }
        }

        public static Task<int> RunStreamingAsync(
            string workingDir,
            string fileName,
            string arguments,
            Action<string, bool> onLine,
            Action<Process> onProcessStarted,
            CancellationToken cancelToken)
        {
            return Task.Run(delegate()
            {
                try
                {
                    ProcessStartInfo psi = new ProcessStartInfo();
                    psi.FileName = fileName;
                    psi.Arguments = arguments;
                    psi.WorkingDirectory = workingDir;
                    psi.UseShellExecute = false;
                    psi.CreateNoWindow = true;
                    psi.RedirectStandardOutput = true;
                    psi.RedirectStandardError = true;
                    psi.StandardOutputEncoding = Encoding.UTF8;
                    psi.StandardErrorEncoding = Encoding.UTF8;

                    using (Process proc = new Process())
                    {
                        proc.StartInfo = psi;
                        proc.OutputDataReceived += delegate(object s, DataReceivedEventArgs e)
                        {
                            if (e.Data != null && onLine != null) onLine(e.Data, false);
                        };
                        proc.ErrorDataReceived += delegate(object s, DataReceivedEventArgs e)
                        {
                            if (e.Data != null && onLine != null) onLine(e.Data, true);
                        };

                        proc.Start();
                        if (onProcessStarted != null) onProcessStarted(proc);
                        proc.BeginOutputReadLine();
                        proc.BeginErrorReadLine();

                        using (cancelToken.Register(delegate()
                        {
                            try
                            {
                                if (!proc.HasExited) proc.Kill();
                            }
                            catch { }
                        }))
                        {
                            proc.WaitForExit();
                        }
                        return proc.ExitCode;
                    }
                }
                catch (Exception ex)
                {
                    if (onLine != null) onLine("Failed to launch " + fileName + ": " + ex.Message, true);
                    return 127;
                }
            });
        }

        public static StackSnapshot QuerySnapshot(string repoRoot)
        {
            StackSnapshot snap = new StackSnapshot();
            string stdout;
            string stderr;

            int infoRc = RunCapture(repoRoot, "docker", "info --format \"{{.ServerVersion}}\"", 8000, out stdout, out stderr);
            if (infoRc != 0)
            {
                snap.DockerReachable = false;
                string msg = (stderr ?? string.Empty).Trim();
                if (string.IsNullOrEmpty(msg)) msg = (stdout ?? string.Empty).Trim();
                snap.ErrorMessage = string.IsNullOrEmpty(msg) ? "Docker daemon is not running." : FirstLine(msg);
                return snap;
            }

            snap.DockerReachable = true;
            snap.DockerVersion = (stdout ?? string.Empty).Trim();

            if (string.IsNullOrEmpty(repoRoot))
            {
                snap.ErrorMessage = "Sentinel repository not located.";
                return snap;
            }

            string psArgs = "compose " + AllProfilesArgs + " ps -a --format \"{{.Name}}|{{.Service}}|{{.State}}|{{.Health}}|{{.Status}}\"";
            int psRc = RunCapture(repoRoot, "docker", psArgs, 12000, out stdout, out stderr);
            if (psRc != 0)
            {
                snap.ErrorMessage = FirstLine((stderr ?? stdout ?? "docker compose ps failed").Trim());
                return snap;
            }

            string[] lines = (stdout ?? string.Empty).Split(new char[] { '\r', '\n' }, StringSplitOptions.RemoveEmptyEntries);
            foreach (string raw in lines)
            {
                string[] parts = raw.Split('|');
                if (parts.Length < 5) continue;
                ServiceRow row = new ServiceRow();
                row.Name = parts[0].Trim();
                row.Service = parts[1].Trim();
                row.State = parts[2].Trim();
                row.Health = parts[3].Trim();
                row.Status = parts[4].Trim();
                row.Profile = SentinelProfiles.Classify(row.Service);
                snap.Services.Add(row);

                bool isRunning = string.Equals(row.State, "running", StringComparison.OrdinalIgnoreCase);
                if (isRunning)
                {
                    if (row.Profile == "collectors") snap.CollectorsActive = true;
                    if (row.Profile == "agents") snap.AgentsActive = true;
                    if (row.Profile == "obs") snap.ObsActive = true;
                    if (string.Equals(row.Service, "ingress", StringComparison.OrdinalIgnoreCase)) snap.IngressUp = true;
                    if (string.Equals(row.Service, "frontend", StringComparison.OrdinalIgnoreCase)) snap.FrontendUp = true;
                    if (string.Equals(row.Service, "grafana", StringComparison.OrdinalIgnoreCase)) snap.GrafanaUp = true;
                }
            }

            snap.Services.Sort(delegate(ServiceRow a, ServiceRow b)
            {
                int pa = ProfileOrder(a.Profile);
                int pb = ProfileOrder(b.Profile);
                if (pa != pb) return pa.CompareTo(pb);
                return string.Compare(a.Service, b.Service, StringComparison.OrdinalIgnoreCase);
            });

            return snap;
        }

        public static string ProbeLoopbackHttps(string url)
        {
            try
            {
                ServicePointManager.SecurityProtocol = SecurityProtocolType.Tls12 | (SecurityProtocolType)3072;
                HttpWebRequest req = (HttpWebRequest)WebRequest.Create(url);
                req.Method = "GET";
                req.Timeout = 5000;
                req.AllowAutoRedirect = false;
                // Loopback ingress uses a local self-signed TLS cert before certbot runs.
                req.ServerCertificateValidationCallback = delegate(object s, X509Certificate c, X509Chain ch, SslPolicyErrors e)
                {
                    return req.RequestUri.IsLoopback;
                };
                using (HttpWebResponse resp = (HttpWebResponse)req.GetResponse())
                {
                    return "HTTP " + (int)resp.StatusCode + " " + resp.StatusDescription;
                }
            }
            catch (WebException ex)
            {
                HttpWebResponse resp = ex.Response as HttpWebResponse;
                if (resp != null)
                {
                    string res = "HTTP " + (int)resp.StatusCode + " " + resp.StatusDescription;
                    resp.Close();
                    return res;
                }
                return "Unreachable (" + ex.Message + ")";
            }
            catch (Exception ex)
            {
                return "Error (" + ex.Message + ")";
            }
        }

        private static int ProfileOrder(string profile)
        {
            if (profile == "core") return 0;
            if (profile == "collectors") return 1;
            if (profile == "agents") return 2;
            if (profile == "obs") return 3;
            return 4;
        }

        private static string FirstLine(string text)
        {
            if (string.IsNullOrEmpty(text)) return string.Empty;
            int idx = text.IndexOfAny(new char[] { '\r', '\n' });
            return idx >= 0 ? text.Substring(0, idx) : text;
        }
    }

    internal sealed class DoubleBufferedListView : ListView
    {
        public DoubleBufferedListView()
        {
            DoubleBuffered = true;
        }
    }

    internal sealed class LauncherForm : Form
    {
        private static readonly Color BgDark = Color.FromArgb(15, 23, 42);
        private static readonly Color BgCard = Color.FromArgb(30, 41, 59);
        private static readonly Color BgInput = Color.FromArgb(17, 24, 39);
        private static readonly Color TextPrimary = Color.FromArgb(241, 245, 249);
        private static readonly Color TextMuted = Color.FromArgb(148, 163, 184);
        private static readonly Color AccentBlue = Color.FromArgb(56, 189, 248);
        private static readonly Color AccentGreen = Color.FromArgb(34, 197, 94);
        private static readonly Color AccentAmber = Color.FromArgb(245, 158, 11);
        private static readonly Color AccentRed = Color.FromArgb(239, 68, 68);

        private string _repoRoot;
        private StackSnapshot _lastSnapshot;
        private bool _isBusy;
        private bool _isRefreshing;
        private CancellationTokenSource _activeCts;
        private System.Windows.Forms.Timer _refreshTimer;

        private Label _lblModeBadge;
        private Label _lblObsBadge;
        private Label _lblRepoPath;
        private Label _lblDockerStatus;
        private Button _btnChangeRepo;
        private Button _btnRefresh;

        private Button _btnAnalyst;
        private Button _btnReasoning;
        private Button _btnStartObs;
        private Button _btnStopObs;
        private Button _btnStopStack;
        private Button _btnDownStack;

        private Button _btnDashboard;
        private Button _btnGrafana;
        private Button _btnHealth;
        private Button _btnOpenFolder;
        private Button _btnDockerDesktop;

        private ComboBox _cmbLogService;
        private Button _btnTailLogs;
        private CheckBox _chkAutoRefresh;
        private CheckBox _chkMinToTray;
        private Button _btnCancel;
        private Button _btnClearLog;

        private DoubleBufferedListView _lvServices;
        private RichTextBox _rtbOutput;
        private NotifyIcon _trayIcon;
        private bool _forceExit;

        public LauncherForm(string initialRepoRoot)
        {
            _repoRoot = initialRepoRoot;
            Text = "Sentinel Control Center";
            Size = new Size(1060, 740);
            MinimumSize = new Size(920, 620);
            StartPosition = FormStartPosition.CenterScreen;
            BackColor = BgDark;
            ForeColor = TextPrimary;
            Font = new Font("Segoe UI", 9.5f, FontStyle.Regular);

            try
            {
                Icon appIcon = Icon.ExtractAssociatedIcon(Application.ExecutablePath);
                if (appIcon != null) Icon = appIcon;
            }
            catch { }

            BuildLayout();
            BuildTrayIcon();
            InitTimer();

            Shown += delegate(object s, EventArgs e)
            {
                AppendLog("Sentinel Control Center ready.", AccentBlue);
                if (string.IsNullOrEmpty(_repoRoot))
                {
                    AppendLog("Repository root not found automatically. Click 'Browse...' to select your Sentinel folder.", AccentAmber);
                }
                else
                {
                    AppendLog("Repository: " + _repoRoot, TextMuted);
                }
                RefreshSnapshotAsync();
            };

            FormClosing += delegate(object s, FormClosingEventArgs e)
            {
                if (!_forceExit && _chkMinToTray != null && _chkMinToTray.Checked && e.CloseReason == CloseReason.UserClosing)
                {
                    e.Cancel = true;
                    Hide();
                    if (_trayIcon != null)
                    {
                        _trayIcon.ShowBalloonTip(2000, "Sentinel Control Center", "Still running in the system tray.", ToolTipIcon.Info);
                    }
                    return;
                }
                if (_refreshTimer != null) _refreshTimer.Stop();
                CancelActiveCommand();
                if (_trayIcon != null)
                {
                    _trayIcon.Visible = false;
                    _trayIcon.Dispose();
                }
            };
        }

        private void BuildLayout()
        {
            TableLayoutPanel root = new TableLayoutPanel();
            root.Dock = DockStyle.Fill;
            root.ColumnCount = 1;
            root.RowCount = 5;
            root.Padding = new Padding(12);
            root.BackColor = BgDark;
            root.RowStyles.Add(new RowStyle(SizeType.Absolute, 68f));   // Header
            root.RowStyles.Add(new RowStyle(SizeType.Absolute, 48f));   // Mode buttons
            root.RowStyles.Add(new RowStyle(SizeType.Absolute, 44f));   // Links & tools
            root.RowStyles.Add(new RowStyle(SizeType.Percent, 55f));    // Services table
            root.RowStyles.Add(new RowStyle(SizeType.Percent, 45f));    // Console log

            // ── Row 0: Header ───────────────────────────────────────────────
            Panel header = new Panel();
            header.Dock = DockStyle.Fill;
            header.BackColor = BgCard;
            header.Padding = new Padding(12, 8, 12, 8);
            header.Margin = new Padding(0, 0, 0, 8);

            Label lblTitle = new Label();
            lblTitle.Text = "SENTINEL";
            lblTitle.Font = new Font("Segoe UI Semibold", 15f, FontStyle.Bold);
            lblTitle.ForeColor = TextPrimary;
            lblTitle.AutoSize = true;
            lblTitle.Location = new Point(12, 8);
            header.Controls.Add(lblTitle);

            _lblModeBadge = MakeBadge("CHECKING...", Color.FromArgb(51, 65, 85), TextPrimary);
            _lblModeBadge.Location = new Point(135, 13);
            header.Controls.Add(_lblModeBadge);

            _lblObsBadge = MakeBadge("+ OBS", Color.FromArgb(88, 28, 135), TextPrimary);
            _lblObsBadge.Location = new Point(310, 13);
            _lblObsBadge.Visible = false;
            header.Controls.Add(_lblObsBadge);

            _lblRepoPath = new Label();
            _lblRepoPath.Text = string.IsNullOrEmpty(_repoRoot) ? "Repo: (not selected)" : "Repo: " + _repoRoot;
            _lblRepoPath.ForeColor = TextMuted;
            _lblRepoPath.Font = new Font("Segoe UI", 8.5f);
            _lblRepoPath.AutoSize = true;
            _lblRepoPath.Location = new Point(14, 38);
            header.Controls.Add(_lblRepoPath);

            _lblDockerStatus = new Label();
            _lblDockerStatus.Text = "Docker: checking...";
            _lblDockerStatus.ForeColor = TextMuted;
            _lblDockerStatus.Font = new Font("Segoe UI", 8.5f);
            _lblDockerStatus.AutoSize = true;
            _lblDockerStatus.Anchor = AnchorStyles.Top | AnchorStyles.Right;
            _lblDockerStatus.Location = new Point(560, 40);
            header.Controls.Add(_lblDockerStatus);

            _btnChangeRepo = MakeButton("Browse...", Color.FromArgb(51, 65, 85), 88);
            _btnChangeRepo.Anchor = AnchorStyles.Top | AnchorStyles.Right;
            _btnChangeRepo.Location = new Point(820, 11);
            _btnChangeRepo.Click += delegate(object s, EventArgs e) { PickRepoFolder(); };
            header.Controls.Add(_btnChangeRepo);

            _btnRefresh = MakeButton("Refresh", Color.FromArgb(3, 105, 161), 88);
            _btnRefresh.Anchor = AnchorStyles.Top | AnchorStyles.Right;
            _btnRefresh.Location = new Point(916, 11);
            _btnRefresh.Click += delegate(object s, EventArgs e) { RefreshSnapshotAsync(); };
            header.Controls.Add(_btnRefresh);

            root.Controls.Add(header, 0, 0);

            // ── Row 1: Mode Controls ────────────────────────────────────────
            FlowLayoutPanel modeBar = new FlowLayoutPanel();
            modeBar.Dock = DockStyle.Fill;
            modeBar.FlowDirection = FlowDirection.LeftToRight;
            modeBar.WrapContents = false;
            modeBar.Margin = new Padding(0, 0, 0, 6);

            _btnAnalyst = MakeButton("Start Analyst (~17.5G)", Color.FromArgb(22, 101, 52), 168);
            _btnAnalyst.Click += delegate(object s, EventArgs e) { StartAnalystMode(); };

            _btnReasoning = MakeButton("Start Reasoning (~23.6G)", Color.FromArgb(107, 33, 168), 178);
            _btnReasoning.Click += delegate(object s, EventArgs e) { StartReasoningMode(); };

            _btnStartObs = MakeButton("+ Start Obs", Color.FromArgb(14, 116, 144), 108);
            _btnStartObs.Click += delegate(object s, EventArgs e) { StartObsProfile(); };

            _btnStopObs = MakeButton("- Stop Obs", Color.FromArgb(51, 65, 85), 100);
            _btnStopObs.Click += delegate(object s, EventArgs e) { StopObsProfile(); };

            _btnStopStack = MakeButton("Stop Stack", Color.FromArgb(161, 98, 7), 105);
            _btnStopStack.Click += delegate(object s, EventArgs e) { StopAllStack(); };

            _btnDownStack = MakeButton("Down (Keep Data)", Color.FromArgb(153, 27, 27), 138);
            _btnDownStack.Click += delegate(object s, EventArgs e) { DownAllStack(); };

            modeBar.Controls.Add(_btnAnalyst);
            modeBar.Controls.Add(_btnReasoning);
            modeBar.Controls.Add(_btnStartObs);
            modeBar.Controls.Add(_btnStopObs);
            modeBar.Controls.Add(_btnStopStack);
            modeBar.Controls.Add(_btnDownStack);
            root.Controls.Add(modeBar, 0, 1);

            // ── Row 2: Quick Links & Diagnostics ────────────────────────────
            FlowLayoutPanel linkBar = new FlowLayoutPanel();
            linkBar.Dock = DockStyle.Fill;
            linkBar.FlowDirection = FlowDirection.LeftToRight;
            linkBar.WrapContents = false;
            linkBar.Margin = new Padding(0, 0, 0, 6);

            _btnDashboard = MakeButton("Open Dashboard", Color.FromArgb(2, 132, 199), 132);
            _btnDashboard.Click += delegate(object s, EventArgs e) { OpenUrl("https://localhost/"); };

            _btnGrafana = MakeButton("Open Grafana", Color.FromArgb(30, 64, 175), 115);
            _btnGrafana.Click += delegate(object s, EventArgs e) { OpenUrl("https://localhost/grafana/"); };

            _btnHealth = MakeButton("Health Probe", Color.FromArgb(51, 65, 85), 108);
            _btnHealth.Click += delegate(object s, EventArgs e) { RunHealthProbeAsync(); };

            _btnOpenFolder = MakeButton("Open Folder", Color.FromArgb(51, 65, 85), 102);
            _btnOpenFolder.Click += delegate(object s, EventArgs e)
            {
                if (!string.IsNullOrEmpty(_repoRoot) && Directory.Exists(_repoRoot))
                {
                    Process.Start("explorer.exe", "\"" + _repoRoot + "\"");
                }
            };

            _btnDockerDesktop = MakeButton("Launch Docker", Color.FromArgb(51, 65, 85), 118);
            _btnDockerDesktop.Visible = !string.IsNullOrEmpty(DockerRunner.FindDockerDesktopExe());
            _btnDockerDesktop.Click += delegate(object s, EventArgs e) { LaunchDockerDesktop(); };

            _cmbLogService = new ComboBox();
            _cmbLogService.DropDownStyle = ComboBoxStyle.DropDownList;
            _cmbLogService.Width = 175;
            _cmbLogService.BackColor = BgInput;
            _cmbLogService.ForeColor = TextPrimary;
            _cmbLogService.FlatStyle = FlatStyle.Flat;
            _cmbLogService.Margin = new Padding(10, 5, 4, 0);

            _btnTailLogs = MakeButton("Tail Logs", Color.FromArgb(51, 65, 85), 86);
            _btnTailLogs.Click += delegate(object s, EventArgs e)
            {
                string selected = _cmbLogService.SelectedItem as string;
                if (!string.IsNullOrEmpty(selected)) TailContainerLogs(selected);
            };

            linkBar.Controls.Add(_btnDashboard);
            linkBar.Controls.Add(_btnGrafana);
            linkBar.Controls.Add(_btnHealth);
            linkBar.Controls.Add(_btnOpenFolder);
            linkBar.Controls.Add(_btnDockerDesktop);
            linkBar.Controls.Add(_cmbLogService);
            linkBar.Controls.Add(_btnTailLogs);
            root.Controls.Add(linkBar, 0, 2);

            // ── Row 3: Services Table ───────────────────────────────────────
            _lvServices = new DoubleBufferedListView();
            _lvServices.Dock = DockStyle.Fill;
            _lvServices.View = View.Details;
            _lvServices.FullRowSelect = true;
            _lvServices.GridLines = false;
            _lvServices.BackColor = BgInput;
            _lvServices.ForeColor = TextPrimary;
            _lvServices.BorderStyle = BorderStyle.FixedSingle;
            _lvServices.Margin = new Padding(0, 0, 0, 8);
            _lvServices.Columns.Add("Service", 165);
            _lvServices.Columns.Add("Profile", 90);
            _lvServices.Columns.Add("Container", 195);
            _lvServices.Columns.Add("State", 90);
            _lvServices.Columns.Add("Health", 95);
            _lvServices.Columns.Add("Status", 360);
            _lvServices.DoubleClick += delegate(object s, EventArgs e)
            {
                if (_lvServices.SelectedItems.Count > 0)
                {
                    string container = _lvServices.SelectedItems[0].SubItems[2].Text;
                    if (!string.IsNullOrEmpty(container)) TailContainerLogs(container);
                }
            };
            root.Controls.Add(_lvServices, 0, 3);

            // ── Row 4: Output Console + Footer controls ─────────────────────
            Panel logContainer = new Panel();
            logContainer.Dock = DockStyle.Fill;
            logContainer.BackColor = BgCard;
            logContainer.Padding = new Padding(8);

            Panel logToolbar = new Panel();
            logToolbar.Dock = DockStyle.Top;
            logToolbar.Height = 32;

            Label lblLogTitle = new Label();
            lblLogTitle.Text = "Output & Logs  (double-click any service row to tail its last 150 lines)";
            lblLogTitle.ForeColor = TextMuted;
            lblLogTitle.Font = new Font("Segoe UI", 8.5f);
            lblLogTitle.AutoSize = true;
            lblLogTitle.Location = new Point(2, 7);
            logToolbar.Controls.Add(lblLogTitle);

            _chkAutoRefresh = new CheckBox();
            _chkAutoRefresh.Text = "Auto-refresh (10s)";
            _chkAutoRefresh.Checked = true;
            _chkAutoRefresh.ForeColor = TextMuted;
            _chkAutoRefresh.AutoSize = true;
            _chkAutoRefresh.Anchor = AnchorStyles.Top | AnchorStyles.Right;
            _chkAutoRefresh.Location = new Point(525, 5);
            logToolbar.Controls.Add(_chkAutoRefresh);

            _chkMinToTray = new CheckBox();
            _chkMinToTray.Text = "Minimize to tray";
            _chkMinToTray.Checked = false;
            _chkMinToTray.ForeColor = TextMuted;
            _chkMinToTray.AutoSize = true;
            _chkMinToTray.Anchor = AnchorStyles.Top | AnchorStyles.Right;
            _chkMinToTray.Location = new Point(665, 5);
            logToolbar.Controls.Add(_chkMinToTray);

            _btnCancel = MakeButton("Cancel", Color.FromArgb(153, 27, 27), 78);
            _btnCancel.Height = 26;
            _btnCancel.Anchor = AnchorStyles.Top | AnchorStyles.Right;
            _btnCancel.Location = new Point(800, 2);
            _btnCancel.Enabled = false;
            _btnCancel.Click += delegate(object s, EventArgs e) { CancelActiveCommand(); };
            logToolbar.Controls.Add(_btnCancel);

            _btnClearLog = MakeButton("Clear", Color.FromArgb(51, 65, 85), 72);
            _btnClearLog.Height = 26;
            _btnClearLog.Anchor = AnchorStyles.Top | AnchorStyles.Right;
            _btnClearLog.Location = new Point(884, 2);
            _btnClearLog.Click += delegate(object s, EventArgs e) { _rtbOutput.Clear(); };
            logToolbar.Controls.Add(_btnClearLog);

            _rtbOutput = new RichTextBox();
            _rtbOutput.Dock = DockStyle.Fill;
            _rtbOutput.ReadOnly = true;
            _rtbOutput.BackColor = BgInput;
            _rtbOutput.ForeColor = TextPrimary;
            _rtbOutput.Font = new Font("Consolas", 9f);
            _rtbOutput.BorderStyle = BorderStyle.None;
            _rtbOutput.WordWrap = false;

            logContainer.Controls.Add(_rtbOutput);
            logContainer.Controls.Add(logToolbar);
            root.Controls.Add(logContainer, 0, 4);

            Controls.Add(root);
        }

        private void BuildTrayIcon()
        {
            _trayIcon = new NotifyIcon();
            _trayIcon.Text = "Sentinel Control Center";
            _trayIcon.Icon = Icon ?? SystemIcons.Application;
            _trayIcon.Visible = true;
            _trayIcon.DoubleClick += delegate(object s, EventArgs e) { RestoreWindow(); };

            ContextMenuStrip menu = new ContextMenuStrip();
            menu.Items.Add("Show Control Center", null, delegate(object s, EventArgs e) { RestoreWindow(); });
            menu.Items.Add("Open Dashboard (https://localhost)", null, delegate(object s, EventArgs e) { OpenUrl("https://localhost/"); });
            menu.Items.Add(new ToolStripSeparator());
            menu.Items.Add("Start Analyst Mode", null, delegate(object s, EventArgs e) { RestoreWindow(); StartAnalystMode(); });
            menu.Items.Add("Start Reasoning Mode", null, delegate(object s, EventArgs e) { RestoreWindow(); StartReasoningMode(); });
            menu.Items.Add("Stop Stack", null, delegate(object s, EventArgs e) { RestoreWindow(); StopAllStack(); });
            menu.Items.Add(new ToolStripSeparator());
            menu.Items.Add("Exit", null, delegate(object s, EventArgs e) { _forceExit = true; Close(); });
            _trayIcon.ContextMenuStrip = menu;
        }

        private void InitTimer()
        {
            _refreshTimer = new System.Windows.Forms.Timer();
            _refreshTimer.Interval = 10000;
            _refreshTimer.Tick += delegate(object s, EventArgs e)
            {
                if (_chkAutoRefresh.Checked && !_isBusy && Visible)
                {
                    RefreshSnapshotAsync();
                }
            };
            _refreshTimer.Start();
        }

        private void RestoreWindow()
        {
            Show();
            WindowState = FormWindowState.Normal;
            Activate();
        }

        private static Label MakeBadge(string text, Color bg, Color fg)
        {
            Label lbl = new Label();
            lbl.Text = "  " + text + "  ";
            lbl.BackColor = bg;
            lbl.ForeColor = fg;
            lbl.Font = new Font("Segoe UI Semibold", 9f, FontStyle.Bold);
            lbl.AutoSize = true;
            lbl.Padding = new Padding(4, 3, 4, 3);
            return lbl;
        }

        private static Button MakeButton(string text, Color bg, int width)
        {
            Button btn = new Button();
            btn.Text = text;
            btn.Width = width;
            btn.Height = 34;
            btn.FlatStyle = FlatStyle.Flat;
            btn.FlatAppearance.BorderColor = Color.FromArgb(71, 85, 105);
            btn.FlatAppearance.BorderSize = 1;
            btn.BackColor = bg;
            btn.ForeColor = TextPrimary;
            btn.Font = new Font("Segoe UI Semibold", 9f);
            btn.Cursor = Cursors.Hand;
            btn.Margin = new Padding(0, 2, 8, 2);
            return btn;
        }

        private void SetBusy(bool busy)
        {
            _isBusy = busy;
            bool hasRepo = !string.IsNullOrEmpty(_repoRoot);
            _btnAnalyst.Enabled = !busy && hasRepo;
            _btnReasoning.Enabled = !busy && hasRepo;
            _btnStartObs.Enabled = !busy && hasRepo;
            _btnStopObs.Enabled = !busy && hasRepo;
            _btnStopStack.Enabled = !busy && hasRepo;
            _btnDownStack.Enabled = !busy && hasRepo;
            _btnHealth.Enabled = !busy && hasRepo;
            _btnTailLogs.Enabled = !busy && hasRepo && _cmbLogService.Items.Count > 0;
            _btnRefresh.Enabled = !busy;
            _btnCancel.Enabled = busy;
        }

        private void CancelActiveCommand()
        {
            if (_activeCts != null)
            {
                try { _activeCts.Cancel(); } catch { }
            }
        }

        private void PickRepoFolder()
        {
            using (FolderBrowserDialog dlg = new FolderBrowserDialog())
            {
                dlg.Description = "Select the Sentinel repository root (containing docker-compose.yml)";
                if (!string.IsNullOrEmpty(_repoRoot) && Directory.Exists(_repoRoot))
                {
                    dlg.SelectedPath = _repoRoot;
                }
                if (dlg.ShowDialog(this) == DialogResult.OK)
                {
                    if (RepoLocator.IsSentinelRepo(dlg.SelectedPath))
                    {
                        _repoRoot = dlg.SelectedPath;
                        _lblRepoPath.Text = "Repo: " + _repoRoot;
                        AppendLog("Repository set to: " + _repoRoot, AccentGreen);
                        RefreshSnapshotAsync();
                    }
                    else
                    {
                        MessageBox.Show(this, "Selected folder does not contain docker-compose.yml, services/, and shared/.", "Not a Sentinel Repo", MessageBoxButtons.OK, MessageBoxIcon.Warning);
                    }
                }
            }
        }

        private async void RefreshSnapshotAsync()
        {
            if (_isBusy || _isRefreshing) return;
            _isRefreshing = true;
            try
            {
                string root = _repoRoot;
                StackSnapshot snap = await Task.Run(delegate() { return DockerRunner.QuerySnapshot(root); });
                if (IsDisposed) return;
                ApplySnapshot(snap);
            }
            finally
            {
                _isRefreshing = false;
            }
        }

        private void ApplySnapshot(StackSnapshot snap)
        {
            _lastSnapshot = snap;
            _lvServices.BeginUpdate();
            _lvServices.Items.Clear();

            string prevSelection = _cmbLogService.SelectedItem as string;
            _cmbLogService.Items.Clear();

            if (!snap.DockerReachable)
            {
                _lblModeBadge.Text = "  DOCKER OFFLINE  ";
                _lblModeBadge.BackColor = Color.FromArgb(153, 27, 27);
                _lblObsBadge.Visible = false;
                _lblDockerStatus.Text = "Docker: offline";
                _lblDockerStatus.ForeColor = AccentRed;
            }
            else
            {
                _lblDockerStatus.Text = "Docker " + snap.DockerVersion;
                _lblDockerStatus.ForeColor = AccentGreen;

                if (snap.CollectorsActive && snap.AgentsActive)
                {
                    _lblModeBadge.Text = "  ANALYST + REASONING  ";
                    _lblModeBadge.BackColor = Color.FromArgb(161, 98, 7);
                }
                else if (snap.CollectorsActive)
                {
                    _lblModeBadge.Text = "  ANALYST MODE  ";
                    _lblModeBadge.BackColor = Color.FromArgb(22, 101, 52);
                }
                else if (snap.AgentsActive)
                {
                    _lblModeBadge.Text = "  REASONING MODE  ";
                    _lblModeBadge.BackColor = Color.FromArgb(107, 33, 168);
                }
                else if (snap.IngressUp || snap.FrontendUp)
                {
                    _lblModeBadge.Text = "  CORE ONLY  ";
                    _lblModeBadge.BackColor = Color.FromArgb(3, 105, 161);
                }
                else
                {
                    _lblModeBadge.Text = "  STOPPED  ";
                    _lblModeBadge.BackColor = Color.FromArgb(51, 65, 85);
                }

                _lblObsBadge.Left = _lblModeBadge.Right + 8;
                _lblObsBadge.Visible = snap.ObsActive;
            }

            foreach (ServiceRow row in snap.Services)
            {
                ListViewItem item = new ListViewItem(row.Service);
                item.SubItems.Add(row.Profile);
                item.SubItems.Add(row.Name);
                item.SubItems.Add(row.State);
                item.SubItems.Add(string.IsNullOrEmpty(row.Health) ? "-" : row.Health);
                item.SubItems.Add(row.Status);

                bool running = string.Equals(row.State, "running", StringComparison.OrdinalIgnoreCase);
                bool unhealthy = string.Equals(row.Health, "unhealthy", StringComparison.OrdinalIgnoreCase);
                bool starting = string.Equals(row.Health, "starting", StringComparison.OrdinalIgnoreCase);

                if (unhealthy) item.ForeColor = AccentRed;
                else if (starting) item.ForeColor = AccentAmber;
                else if (running) item.ForeColor = AccentGreen;
                else item.ForeColor = TextMuted;

                _lvServices.Items.Add(item);
                if (!string.IsNullOrEmpty(row.Name))
                {
                    _cmbLogService.Items.Add(row.Name);
                }
            }

            if (_cmbLogService.Items.Count > 0)
            {
                if (!string.IsNullOrEmpty(prevSelection) && _cmbLogService.Items.Contains(prevSelection))
                {
                    _cmbLogService.SelectedItem = prevSelection;
                }
                else
                {
                    _cmbLogService.SelectedIndex = 0;
                }
            }

            _lvServices.EndUpdate();
            SetBusy(_isBusy);
        }

        private async Task RunDockerStepsAsync(string title, string[] dockerArgList)
        {
            if (_isBusy) return;
            if (string.IsNullOrEmpty(_repoRoot))
            {
                MessageBox.Show(this, "Please select the Sentinel repository folder first.", "Repo Not Set", MessageBoxButtons.OK, MessageBoxIcon.Warning);
                return;
            }

            SetBusy(true);
            _activeCts = new CancellationTokenSource();
            AppendLog("", TextPrimary);
            AppendLog("==> " + title, AccentBlue);

            try
            {
                foreach (string args in dockerArgList)
                {
                    if (_activeCts.IsCancellationRequested) break;
                    AppendLog("$ docker " + args, TextMuted);
                    int rc = await DockerRunner.RunStreamingAsync(
                        _repoRoot,
                        "docker",
                        args,
                        delegate(string line, bool isErr)
                        {
                            AppendLog(line, isErr ? AccentAmber : TextPrimary);
                        },
                        null,
                        _activeCts.Token);

                    if (_activeCts.IsCancellationRequested)
                    {
                        AppendLog("Command cancelled by user.", AccentAmber);
                        break;
                    }
                    if (rc != 0)
                    {
                        AppendLog("Exited with code " + rc + ".", AccentRed);
                        break;
                    }
                }
                if (!_activeCts.IsCancellationRequested)
                {
                    AppendLog("Done: " + title, AccentGreen);
                }
            }
            finally
            {
                if (_activeCts != null)
                {
                    _activeCts.Dispose();
                    _activeCts = null;
                }
                SetBusy(false);
                RefreshSnapshotAsync();
            }
        }

        private async void StartAnalystMode()
        {
            if (_isBusy || string.IsNullOrEmpty(_repoRoot)) return;
            string root = _repoRoot;
            StackSnapshot snap = await Task.Run(delegate() { return DockerRunner.QuerySnapshot(root); });
            if (IsDisposed) return;
            List<string> steps = new List<string>();
            if (snap != null && snap.AgentsActive)
            {
                steps.Add("compose --profile agents stop " + SentinelProfiles.AgentServiceArgs);
                steps.Add("compose --profile agents rm -f " + SentinelProfiles.AgentServiceArgs);
            }
            steps.Add("compose --profile collectors up -d");
            await RunDockerStepsAsync("Start Analyst Mode (collectors + dashboard)", steps.ToArray());
        }

        private async void StartReasoningMode()
        {
            if (_isBusy || string.IsNullOrEmpty(_repoRoot)) return;
            string root = _repoRoot;
            StackSnapshot snap = await Task.Run(delegate() { return DockerRunner.QuerySnapshot(root); });
            if (IsDisposed) return;
            List<string> steps = new List<string>();
            if (snap != null && snap.CollectorsActive)
            {
                steps.Add("compose --profile collectors stop " + SentinelProfiles.CollectorServiceArgs);
                steps.Add("compose --profile collectors rm -f " + SentinelProfiles.CollectorServiceArgs);
            }
            steps.Add("compose --profile agents up -d");
            await RunDockerStepsAsync("Start Reasoning Mode (LLM agents + dashboard)", steps.ToArray());
        }

        private async void StartObsProfile()
        {
            await RunDockerStepsAsync("Start Observability (Prometheus + Grafana + Kafka UI)", new string[]
            {
                "compose --profile obs up -d"
            });
        }

        private async void StopObsProfile()
        {
            await RunDockerStepsAsync("Stop Observability services", new string[]
            {
                "compose --profile obs stop prometheus grafana kafka-ui"
            });
        }

        private async void StopAllStack()
        {
            await RunDockerStepsAsync("Stop Sentinel stack (keeping containers & volumes)", new string[]
            {
                "compose " + DockerRunner.AllProfilesArgs + " stop"
            });
        }

        private async void DownAllStack()
        {
            DialogResult res = MessageBox.Show(
                this,
                "Stop and remove all Sentinel containers?\n\nPersistent data volumes (TimescaleDB, Neo4j, Redis, Qdrant, Ollama) are preserved.",
                "Confirm Compose Down",
                MessageBoxButtons.YesNo,
                MessageBoxIcon.Question);
            if (res != DialogResult.Yes) return;

            await RunDockerStepsAsync("Down Sentinel stack (volumes preserved)", new string[]
            {
                "compose " + DockerRunner.AllProfilesArgs + " down"
            });
        }

        private async void TailContainerLogs(string containerName)
        {
            if (!Regex.IsMatch(containerName, @"^[A-Za-z0-9_.-]+$")) return;
            await RunDockerStepsAsync("Tail last 150 lines: " + containerName, new string[]
            {
                "logs --tail 150 " + containerName
            });
        }

        private async void RunHealthProbeAsync()
        {
            if (_isBusy || string.IsNullOrEmpty(_repoRoot)) return;
            SetBusy(true);
            AppendLog("", TextPrimary);
            AppendLog("==> Running Sentinel Health Probe...", AccentBlue);

            try
            {
                string root = _repoRoot;
                StackSnapshot snap = await Task.Run(delegate() { return DockerRunner.QuerySnapshot(root); });
                ApplySnapshot(snap);

                if (!snap.DockerReachable)
                {
                    AppendLog("  [FAIL] Docker daemon: " + snap.ErrorMessage, AccentRed);
                    return;
                }
                AppendLog("  [OK]   Docker daemon v" + snap.DockerVersion, AccentGreen);

                int cfgRc = await Task.Run(delegate()
                {
                    string o;
                    string e;
                    return DockerRunner.RunCapture(root, "docker", "compose " + DockerRunner.AllProfilesArgs + " config --quiet", 15000, out o, out e);
                });
                if (cfgRc == 0) AppendLog("  [OK]   docker-compose.yml config valid (--quiet)", AccentGreen);
                else AppendLog("  [FAIL] docker-compose.yml validation failed (exit " + cfgRc + ")", AccentRed);

                int running = 0;
                int unhealthy = 0;
                foreach (ServiceRow row in snap.Services)
                {
                    if (string.Equals(row.State, "running", StringComparison.OrdinalIgnoreCase)) running++;
                    if (string.Equals(row.Health, "unhealthy", StringComparison.OrdinalIgnoreCase))
                    {
                        unhealthy++;
                        AppendLog("  [FAIL] " + row.Service + " (" + row.Name + "): " + row.Status, AccentRed);
                    }
                }
                AppendLog("  [INFO] Running containers: " + running + " / " + snap.Services.Count + " created" + (unhealthy > 0 ? " (" + unhealthy + " unhealthy)" : ""), unhealthy > 0 ? AccentAmber : TextPrimary);

                if (snap.IngressUp)
                {
                    string healthRes = await Task.Run(delegate() { return DockerRunner.ProbeLoopbackHttps("https://127.0.0.1/health"); });
                    bool ok = healthRes.StartsWith("HTTP 200", StringComparison.Ordinal);
                    AppendLog("  [" + (ok ? "OK" : "WARN") + "]   https://localhost/health -> " + healthRes, ok ? AccentGreen : AccentAmber);

                    string uiRes = await Task.Run(delegate() { return DockerRunner.ProbeLoopbackHttps("https://127.0.0.1/"); });
                    bool uiOk = uiRes.StartsWith("HTTP 2", StringComparison.Ordinal) || uiRes.StartsWith("HTTP 3", StringComparison.Ordinal);
                    AppendLog("  [" + (uiOk ? "OK" : "WARN") + "]   https://localhost/ -> " + uiRes, uiOk ? AccentGreen : AccentAmber);
                }
                else
                {
                    AppendLog("  [--]   Ingress is not running (dashboard offline).", TextMuted);
                }

                if (snap.GrafanaUp && snap.IngressUp)
                {
                    string gRes = await Task.Run(delegate() { return DockerRunner.ProbeLoopbackHttps("https://127.0.0.1/grafana/api/health"); });
                    bool gOk = gRes.StartsWith("HTTP 200", StringComparison.Ordinal);
                    AppendLog("  [" + (gOk ? "OK" : "WARN") + "]   https://localhost/grafana/ -> " + gRes, gOk ? AccentGreen : AccentAmber);
                }
            }
            finally
            {
                SetBusy(false);
            }
        }

        private void OpenUrl(string url)
        {
            try
            {
                Process.Start(new ProcessStartInfo(url) { UseShellExecute = true });
                AppendLog("Opened " + url, AccentBlue);
            }
            catch (Exception ex)
            {
                AppendLog("Could not open " + url + ": " + ex.Message, AccentRed);
            }
        }

        private void LaunchDockerDesktop()
        {
            string exe = DockerRunner.FindDockerDesktopExe();
            if (string.IsNullOrEmpty(exe))
            {
                AppendLog("Docker Desktop executable not found in standard locations.", AccentAmber);
                return;
            }
            try
            {
                Process.Start(new ProcessStartInfo(exe) { UseShellExecute = true });
                AppendLog("Launched Docker Desktop. Click Refresh once the engine is ready.", AccentGreen);
            }
            catch (Exception ex)
            {
                AppendLog("Failed to launch Docker Desktop: " + ex.Message, AccentRed);
            }
        }

        private void AppendLog(string line, Color color)
        {
            if (IsDisposed) return;
            if (InvokeRequired)
            {
                try
                {
                    BeginInvoke(new Action<string, Color>(AppendLog), line, color);
                }
                catch { }
                return;
            }

            if (_rtbOutput.TextLength > 200000)
            {
                _rtbOutput.Clear();
            }
            string prefix = string.IsNullOrEmpty(line) ? string.Empty : ("[" + DateTime.Now.ToString("HH:mm:ss") + "] ");
            _rtbOutput.SelectionStart = _rtbOutput.TextLength;
            _rtbOutput.SelectionLength = 0;
            _rtbOutput.SelectionColor = color;
            _rtbOutput.AppendText(prefix + line + Environment.NewLine);
            _rtbOutput.SelectionColor = _rtbOutput.ForeColor;
            _rtbOutput.ScrollToCaret();
        }
    }

    internal static class Program
    {
        private const string Version = "1.0.0";

        [STAThread]
        private static int Main(string[] args)
        {
            string explicitDir = null;
            string cliAction = null;

            for (int i = 0; i < args.Length; i++)
            {
                string arg = args[i];
                if ((arg == "--dir" || arg == "-d") && i + 1 < args.Length)
                {
                    explicitDir = args[++i];
                }
                else if (arg == "--help" || arg == "-h" || arg == "/?")
                {
                    cliAction = "help";
                }
                else if (arg == "--version" || arg == "-v")
                {
                    cliAction = "version";
                }
                else if (arg == "--check-root")
                {
                    cliAction = "check-root";
                }
                else if (arg == "--status" || arg == "--analyst" || arg == "--reasoning" || arg == "--obs" || arg == "--stop" || arg == "--open")
                {
                    cliAction = arg.TrimStart('-');
                }
            }

            string repoRoot = RepoLocator.FindRepoRoot(explicitDir);

            if (cliAction != null)
            {
                // Attach to parent terminal when invoked from PowerShell/CMD if stdout is not redirected.
                if (!Console.IsOutputRedirected)
                {
                    NativeMethods.AttachConsole(NativeMethods.ATTACH_PARENT_PROCESS);
                }
                return RunCli(cliAction, repoRoot);
            }

            try { NativeMethods.SetProcessDPIAware(); } catch { }
            Application.EnableVisualStyles();
            Application.SetCompatibleTextRenderingDefault(false);
            Application.Run(new LauncherForm(repoRoot));
            return 0;
        }

        private static int RunCli(string action, string repoRoot)
        {
            if (action == "help")
            {
                Console.WriteLine("Sentinel Control Center v" + Version);
                Console.WriteLine("Usage: Sentinel.exe [options]");
                Console.WriteLine("  (no args)         Launch the desktop Control Center GUI");
                Console.WriteLine("  --dir <path>      Explicit Sentinel repository path");
                Console.WriteLine("  --check-root      Verify Sentinel repository detection and exit");
                Console.WriteLine("  --status          Print Docker and running service status");
                Console.WriteLine("  --analyst         Switch to Analyst mode (--profile collectors)");
                Console.WriteLine("  --reasoning       Switch to Reasoning mode (--profile agents)");
                Console.WriteLine("  --obs             Start Observability profile (--profile obs)");
                Console.WriteLine("  --stop            Stop all Sentinel containers (keeps volumes)");
                Console.WriteLine("  --open            Open https://localhost/ in the default browser");
                Console.WriteLine("  --version         Print version");
                return 0;
            }

            if (action == "version")
            {
                Console.WriteLine("Sentinel.exe " + Version);
                return 0;
            }

            if (action == "check-root")
            {
                if (string.IsNullOrEmpty(repoRoot))
                {
                    Console.Error.WriteLine("Sentinel repository root not found.");
                    return 1;
                }
                Console.WriteLine(repoRoot);
                return 0;
            }

            if (action == "open")
            {
                Process.Start(new ProcessStartInfo("https://localhost/") { UseShellExecute = true });
                return 0;
            }

            if (string.IsNullOrEmpty(repoRoot))
            {
                Console.Error.WriteLine("Sentinel repository root not found. Pass --dir <path>.");
                return 1;
            }

            if (action == "status")
            {
                StackSnapshot snap = DockerRunner.QuerySnapshot(repoRoot);
                if (!snap.DockerReachable)
                {
                    Console.Error.WriteLine("Docker offline: " + snap.ErrorMessage);
                    return 1;
                }
                Console.WriteLine("Repo:   " + repoRoot);
                Console.WriteLine("Docker: " + snap.DockerVersion);
                string mode = snap.CollectorsActive && snap.AgentsActive ? "analyst+reasoning"
                    : snap.CollectorsActive ? "analyst"
                    : snap.AgentsActive ? "reasoning"
                    : snap.IngressUp ? "core" : "stopped";
                Console.WriteLine("Mode:   " + mode + (snap.ObsActive ? " + obs" : string.Empty));
                foreach (ServiceRow r in snap.Services)
                {
                    Console.WriteLine(string.Format("  {0,-22} {1,-10} {2,-9} {3}", r.Service, r.Profile, r.State, r.Status));
                }
                return 0;
            }

            List<string> steps = new List<string>();
            if (action == "analyst")
            {
                StackSnapshot snap = DockerRunner.QuerySnapshot(repoRoot);
                if (snap.AgentsActive)
                {
                    steps.Add("compose --profile agents stop " + SentinelProfiles.AgentServiceArgs);
                    steps.Add("compose --profile agents rm -f " + SentinelProfiles.AgentServiceArgs);
                }
                steps.Add("compose --profile collectors up -d");
            }
            else if (action == "reasoning")
            {
                StackSnapshot snap = DockerRunner.QuerySnapshot(repoRoot);
                if (snap.CollectorsActive)
                {
                    steps.Add("compose --profile collectors stop " + SentinelProfiles.CollectorServiceArgs);
                    steps.Add("compose --profile collectors rm -f " + SentinelProfiles.CollectorServiceArgs);
                }
                steps.Add("compose --profile agents up -d");
            }
            else if (action == "obs")
            {
                steps.Add("compose --profile obs up -d");
            }
            else if (action == "stop")
            {
                steps.Add("compose " + DockerRunner.AllProfilesArgs + " stop");
            }

            if (steps.Count > 0)
            {
                foreach (string args in steps)
                {
                    Console.WriteLine("> docker " + args);
                    string o;
                    string e;
                    int rc = DockerRunner.RunCapture(repoRoot, "docker", args, 300000, out o, out e);
                    if (!string.IsNullOrEmpty(o)) Console.Write(o);
                    if (!string.IsNullOrEmpty(e)) Console.Error.Write(e);
                    if (rc != 0) return rc;
                }
                return 0;
            }

            return 1;
        }
    }
}
