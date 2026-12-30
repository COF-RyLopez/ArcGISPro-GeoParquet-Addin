using ArcGIS.Desktop.Core;
using ArcGIS.Desktop.Core.Events;
using ArcGIS.Desktop.Framework;
using ArcGIS.Desktop.Framework.Threading.Tasks;
using ArcGIS.Desktop.Framework.Contracts;
using System;
using System.Diagnostics;
using System.IO;
using System.Text;
using System.Threading.Tasks;
using System.Windows.Input;
using System.Windows.Forms;
using DuckDBGeoparquet.Services;

namespace DuckDBGeoparquet.Views
{
    internal class MfcDockpaneViewModel : DockPane
    {
        private const string _dockPaneID = "DuckDBGeoparquet_Views_MfcDockpane_V2";
        private const string DefaultMfcFileName = "OvertureData.mfc";
        private const string AddExistingMfcCommandId = "esri_bdc_addExistingBDConnectionButton";

        protected MfcDockpaneViewModel() {
            BrowseCustomDataFolderCommand = new RelayCommand(() => BrowseCustomDataFolder());
            BrowseMfcLocationCommand = new RelayCommand(() => BrowseMfcLocation());
            CreateMfcCommand = new RelayCommand(async () => await CreateMfcAsync(), () => CanCreateMfc());
            OpenMfcFolderCommand = new RelayCommand(() => OpenMfcFolder(), () => CanUseCreatedMfc());
            CopyMfcPathCommand = new RelayCommand(() => CopyMfcPath(), () => CanUseCreatedMfc());
            AddMfcToProjectCommand = new RelayCommand(async () => await AddMfcToProjectAsync(), () => CanUseCreatedMfc());

            // Default output under the add-in's data base, matching the wizard
            // (<project>\OvertureProAddinData\Connections, MyDocuments fallback).
            UseProjectOutputFolder();
            ProjectOpenedEvent.Subscribe(OnProjectOpened);
        }

        private string _projectOutputPath;

        private void UseProjectOutputFolder()
        {
            string projectPath = Path.Combine(ProjectDataLocator.GetAddinDataBase(), "Connections");
            if (MfcOutputPath == _projectOutputPath) MfcOutputPath = projectPath; // else the user picked one
            _projectOutputPath = projectPath;
        }

        // The pane outlives the project it was opened in.
        private void OnProjectOpened(ProjectEventArgs args) =>
            FrameworkApplication.Current.Dispatcher.InvokeAsync(UseProjectOutputFolder);

        protected override Task InitializeAsync()
        {
            return base.InitializeAsync();
        }

        /// <summary>Pro calls this for the pane's ? button and F1.</summary>
        protected override void OnHelpRequested() => PaneHelp.Open(PaneHelp.CreateMfc);

        internal static void Show() => DockPaneHelper.Activate<MfcDockpaneViewModel>(_dockPaneID);

        private bool _usePreviouslyLoadedData = true;
        public bool UsePreviouslyLoadedData
        {
            get => _usePreviouslyLoadedData;
            set
            {
                SetProperty(ref _usePreviouslyLoadedData, value);
                NotifyPropertyChanged(nameof(UseCustomDataFolder));
                NotifyPropertyChanged(nameof(DataSourceIndex));
                ((RelayCommand)CreateMfcCommand).RaiseCanExecuteChanged();
            }
        }

        /// <summary>The Data list's position: 0 is the newest download, 1 the user's own folder.</summary>
        public int DataSourceIndex
        {
            get => UsePreviouslyLoadedData ? 0 : 1;
            set { if (value >= 0) UsePreviouslyLoadedData = value == 0; }
        }

        public bool UseCustomDataFolder => !_usePreviouslyLoadedData;

        private string _customDataFolderPath;
        public string CustomDataFolderPath
        {
            get => _customDataFolderPath;
            set
            {
                SetProperty(ref _customDataFolderPath, value);
                ((RelayCommand)CreateMfcCommand).RaiseCanExecuteChanged();
            }
        }

        private string _mfcOutputPath;
        public string MfcOutputPath
        {
            get => _mfcOutputPath;
            set
            {
                if (SetProperty(ref _mfcOutputPath, value))
                {
                    LastCreatedMfcFilePath = null;
                }
                ((RelayCommand)CreateMfcCommand).RaiseCanExecuteChanged();
            }
        }

        private bool _isCreatingMfc;
        public bool IsCreatingMfc
        {
            get => _isCreatingMfc;
            set => SetProperty(ref _isCreatingMfc, value);
        }

        private string _statusText = "Ready";
        public string StatusText
        {
            get => _statusText;
            set => SetProperty(ref _statusText, value);
        }

        private string _mfcLogText = string.Empty;
        public string MfcLogText
        {
            get => _mfcLogText;
            set => SetProperty(ref _mfcLogText, value);
        }

        private bool _isLogExpanded;
        /// <summary>The log opens by itself only when creating the MFC failed.</summary>
        public bool IsLogExpanded
        {
            get => _isLogExpanded;
            set => SetProperty(ref _isLogExpanded, value);
        }

        private string _lastCreatedMfcFilePath;
        public string LastCreatedMfcFilePath
        {
            get => _lastCreatedMfcFilePath;
            set
            {
                if (SetProperty(ref _lastCreatedMfcFilePath, value))
                {
                    NotifyPropertyChanged(nameof(HasCreatedMfc));
                    RaiseCreatedMfcCommandsChanged();
                }
            }
        }

        public bool HasCreatedMfc => CanUseCreatedMfc();

        public ICommand BrowseCustomDataFolderCommand { get; }
        public ICommand BrowseMfcLocationCommand { get; }
        public ICommand CreateMfcCommand { get; }
        public ICommand OpenMfcFolderCommand { get; }
        public ICommand CopyMfcPathCommand { get; }
        public ICommand AddMfcToProjectCommand { get; }

        private bool CanCreateMfc()
        {
            if (IsCreatingMfc) return false;
            if (UseCustomDataFolder && string.IsNullOrWhiteSpace(CustomDataFolderPath)) return false;
            if (string.IsNullOrWhiteSpace(MfcOutputPath)) return false;
            return true;
        }

        private bool CanUseCreatedMfc()
        {
            return !string.IsNullOrWhiteSpace(LastCreatedMfcFilePath)
                   && File.Exists(LastCreatedMfcFilePath);
        }

        private void BrowseCustomDataFolder()
        {
            string folder = UiActions.BrowseForFolder("Select Folder Containing GeoParquet Files", CustomDataFolderPath);
            if (folder != null)
                CustomDataFolderPath = folder;
        }

        private void BrowseMfcLocation()
        {
            string folder = UiActions.BrowseForFolder("Select Output Folder for MFC", MfcOutputPath);
            if (folder != null)
                MfcOutputPath = folder;
        }

        private async Task CreateMfcAsync()
        {
            var logBuilder = new StringBuilder();

            void LogMessage(string message)
            {
                if (string.IsNullOrWhiteSpace(message))
                    return;

                AddinLog.Write(message);
                if (logBuilder.Length > 0)
                    logBuilder.AppendLine();

                logBuilder.Append(message);
                MfcLogText = logBuilder.ToString();
            }

            try
            {
                IsCreatingMfc = true;
                ((RelayCommand)CreateMfcCommand).RaiseCanExecuteChanged();
                StatusText = "Creating Multifile Feature Connection (MFC)...";
                MfcLogText = string.Empty;
                LastCreatedMfcFilePath = null;

                string sourceDataPath;
                if (UsePreviouslyLoadedData)
                {
                    // Newest download in the project's data folder or the folder picked under
                    // Save options: the folder that directly holds the per-type subfolders the MFC needs.
                    sourceDataPath = ProjectDataLocator.GetNewestLoadedReleaseFolder()
                        ?? throw new InvalidOperationException("No downloaded data was found. Download data with the Data Loader first, or choose a folder.");
                }
                else
                {
                    sourceDataPath = CustomDataFolderPath;
                }

                if (string.IsNullOrWhiteSpace(sourceDataPath) || !Directory.Exists(sourceDataPath))
                {
                    throw new DirectoryNotFoundException($"Source data directory not found: {sourceDataPath}");
                }

                string outputMfcFilePath = ResolveMfcFilePath(MfcOutputPath);
                string outputDirectory = Path.GetDirectoryName(outputMfcFilePath);
                if (string.IsNullOrWhiteSpace(outputDirectory))
                {
                    throw new DirectoryNotFoundException($"MFC output directory could not be resolved from: {MfcOutputPath}");
                }

                if (!Directory.Exists(outputDirectory))
                {
                    Directory.CreateDirectory(outputDirectory);
                }

                LogMessage($"Source data folder: {sourceDataPath}");
                LogMessage($"Output MFC file: {outputMfcFilePath}");

                // Off the UI thread: DuckDB runs synchronously. Log lines come back through
                // Progress, which posts them to the UI thread in order.
                var progress = new Progress<string>(LogMessage);
                bool created = await Task.Run(() => MfcUtility.GenerateMfcFileAsync(
                    sourceDataPath,
                    outputMfcFilePath,
                    message => ((IProgress<string>)progress).Report(message)));

                if (!created)
                {
                    StatusText = "MFC creation failed. Review the log details below.";
                }
                else
                {
                    LastCreatedMfcFilePath = outputMfcFilePath;
                    try
                    {
                        MfcReferenceStore.Record(MfcReferenceStore.DefaultPath, outputMfcFilePath, sourceDataPath);
                    }
                    catch (Exception ex)
                    {
                        LogMessage($"Could not record this MFC, so Remove old downloads may offer to delete its data: {ex.Message}");
                    }
                    StatusText = $"MFC created successfully: {outputMfcFilePath}";
                    ArcGIS.Desktop.Framework.Dialogs.MessageBox.Show(
                        $"Multifile Feature Connection created successfully:\n{outputMfcFilePath}",
                        "Success");
                }
            }
            catch (Exception ex)
            {
                StatusText = $"Error creating MFC: {ex.Message}";
                LogMessage(ex.ToString());
                AddinLog.Write(ex);
            }
            finally
            {
                IsCreatingMfc = false;
                IsLogExpanded = LastCreatedMfcFilePath == null;
                ((RelayCommand)CreateMfcCommand).RaiseCanExecuteChanged();
            }
        }

        private void OpenMfcFolder()
        {
            try
            {
                string folderPath = Path.GetDirectoryName(LastCreatedMfcFilePath);
                if (string.IsNullOrWhiteSpace(folderPath) || !Directory.Exists(folderPath))
                {
                    StatusText = "MFC output folder was not found.";
                    return;
                }

                UiActions.OpenInShell(folderPath);
            }
            catch (Exception ex)
            {
                StatusText = $"Could not open MFC folder: {ex.Message}";
                AddinLog.Write(ex);
            }
        }

        private void CopyMfcPath()
        {
            try
            {
                if (!CanUseCreatedMfc())
                {
                    StatusText = "No created MFC path is available to copy.";
                    return;
                }

                UiActions.CopyToClipboard(LastCreatedMfcFilePath);
                StatusText = "MFC path copied to clipboard.";
            }
            catch (Exception ex)
            {
                StatusText = $"Could not copy MFC path: {ex.Message}";
                AddinLog.Write(ex);
            }
        }

        private async Task AddMfcToProjectAsync()
        {
            try
            {
                if (!CanUseCreatedMfc())
                {
                    StatusText = "Create an MFC before adding it to the project.";
                    return;
                }

                string mfcPath = LastCreatedMfcFilePath;
                UiActions.CopyToClipboard(mfcPath);

                // Add the .mfc straight to the project through the SDK. The old route ran
                // Pro's own "Add Multifile Feature Connection" button by id, and that id is
                // gone in Pro 3.8, so it is only a fallback now.
                bool added = await QueuedTask.Run(() =>
                {
                    if (ItemFactory.Instance.Create(mfcPath) is not IProjectItem projectItem)
                        return false;
                    return Project.Current.AddItem(projectItem);
                });
                if (added)
                {
                    StatusText = "Added the MFC to the project. Find it in the Catalog pane under Multifile Feature Connections.";
                    return;
                }

                var addMfcCommand = FrameworkApplication.ExecuteCommand(AddExistingMfcCommandId);
                if (addMfcCommand != null)
                {
                    await addMfcCommand();
                    StatusText = "ArcGIS Pro Add MFC dialog opened. The MFC path was copied to the clipboard.";
                    return;
                }

                StatusText = "Could not add the MFC automatically. Its path is copied: in the Catalog pane, right-click Multifile Feature Connections, choose Add Multifile Feature Connection, and paste the path.";
            }
            catch (Exception ex)
            {
                StatusText = $"Could not open ArcGIS Pro Add MFC command: {ex.Message}";
                AddinLog.Write(ex);
            }
        }

        private void RaiseCreatedMfcCommandsChanged()
        {
            (OpenMfcFolderCommand as RelayCommand)?.RaiseCanExecuteChanged();
            (CopyMfcPathCommand as RelayCommand)?.RaiseCanExecuteChanged();
            (AddMfcToProjectCommand as RelayCommand)?.RaiseCanExecuteChanged();
        }

        private static string ResolveMfcFilePath(string outputPath)
        {
            string trimmedPath = outputPath?.Trim();
            if (string.IsNullOrWhiteSpace(trimmedPath))
                return trimmedPath;

            return string.Equals(Path.GetExtension(trimmedPath), ".mfc", StringComparison.OrdinalIgnoreCase)
                ? trimmedPath
                : Path.Combine(trimmedPath, DefaultMfcFileName);
        }

    }
}
