using System.Linq;
using System.Windows;
using System.Windows.Controls;
using DuckDBGeoparquet.Models;

namespace DuckDBGeoparquet.Views
{
    public partial class OvertureGeocoderDockpaneView : UserControl
    {
        public OvertureGeocoderDockpaneView()
        {
            InitializeComponent();
        }

        private void ResultsListBox_SelectionChanged(object sender, SelectionChangedEventArgs e)
        {
            if (DataContext is OvertureGeocoderDockpaneViewModel viewModel &&
                sender is ListBox listBox)
            {
                viewModel.SetSelectedCandidates(listBox.SelectedItems.Cast<GeocodeCandidate>());
            }
        }

        /// <summary>Pro's search box raises this on Enter and on its magnifier.</summary>
        private void SearchTextBox_Search(object sender, RoutedEventArgs e)
        {
            if (DataContext is not OvertureGeocoderDockpaneViewModel viewModel)
                return;
            if (sender is TextBox box)
                viewModel.SearchQuery = box.Text;
            if (viewModel.SearchAddressCommand.CanExecute(null))
                viewModel.SearchAddressCommand.Execute(null);
        }
    }
}
